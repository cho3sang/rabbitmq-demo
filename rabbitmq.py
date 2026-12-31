import copy
import os
import time
from typing import Callable, Optional

import pika


DEFAULT_QUEUE = "test_queue"
DEFAULT_DEAD_LETTER_QUEUE = "test_queue.dlq"
RETRY_COUNT_HEADER = "x-retry-count"


class RabbitMQ:
    def __init__(self) -> None:
        host = os.getenv("RABBITMQ_HOST", "localhost")
        port = int(os.getenv("RABBITMQ_PORT", "5672"))
        user = os.getenv("RABBITMQ_USER", "guest")
        password = os.getenv("RABBITMQ_PASSWORD", "guest")
        heartbeat = int(os.getenv("RABBITMQ_HEARTBEAT", "60"))
        max_retries = int(os.getenv("RABBITMQ_CONNECT_RETRIES", "5"))
        retry_delay = float(os.getenv("RABBITMQ_RETRY_DELAY", "1.0"))

        credentials = pika.PlainCredentials(user, password)
        parameters = pika.ConnectionParameters(
            host=host,
            port=port,
            credentials=credentials,
            heartbeat=heartbeat,
        )

        # These cover a message whose handler failed. The settings above only
        # cover connecting to the broker.
        self.max_message_retries = int(os.getenv("RABBITMQ_MESSAGE_RETRIES", "3"))
        self.message_retry_delay = float(os.getenv("RABBITMQ_MESSAGE_RETRY_DELAY", "5.0"))

        self.connection = None
        self.channel = None

        for attempt in range(1, max_retries + 1):
            try:
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()
                # Make basic_publish wait until the broker has the message.
                self.channel.confirm_delivery()
                return
            except (pika.exceptions.AMQPConnectionError, OSError) as exc:
                if attempt == max_retries:
                    raise ConnectionError(
                        f"Unable to connect to RabbitMQ at {host}:{port} "
                        f"after {max_retries} attempts."
                    ) from exc

                # retry_delay is the base delay; each retry doubles the wait time.
                delay = retry_delay * (2 ** (attempt - 1))
                print(
                    f"RabbitMQ not ready yet (attempt {attempt}/{max_retries}). "
                    f"Retrying in {delay:.1f}s..."
                )
                time.sleep(delay)

    def declare_queue(
        self,
        queue_name: str,
        dead_letter_queue: Optional[str] = DEFAULT_DEAD_LETTER_QUEUE,
    ) -> None:
        arguments = None

        if dead_letter_queue:
            self.channel.queue_declare(queue=dead_letter_queue, durable=True)
            arguments = {
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": dead_letter_queue,
            }

        self.channel.queue_declare(
            queue=queue_name,
            durable=True,
            arguments=arguments,
        )

    def publish(
        self,
        queue_name: str,
        message: str,
        dead_letter_queue: Optional[str] = DEFAULT_DEAD_LETTER_QUEUE,
    ) -> None:
        self.declare_queue(queue_name, dead_letter_queue)
        self.channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=message,
            properties=pika.BasicProperties(delivery_mode=2),
        )

    def consume(
        self,
        queue_name: str,
        callback: Callable,
        dead_letter_queue: Optional[str] = DEFAULT_DEAD_LETTER_QUEUE,
    ) -> None:
        self.declare_queue(queue_name, dead_letter_queue)
        retry_queue = self.declare_retry_queue(queue_name)

        def wrapped_callback(channel, method, properties, body):
            try:
                callback(channel, method, properties, body)
            except Exception as exc:
                # Do not re-raise: that would end start_consuming() and stop the
                # worker, so one bad message would block all the good ones.
                self._handle_failure(channel, method, properties, body, retry_queue, exc)
            else:
                channel.basic_ack(delivery_tag=method.delivery_tag)

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=queue_name, on_message_callback=wrapped_callback)
        self.channel.start_consuming()

    def declare_retry_queue(self, queue_name: str) -> str:
        """Create the waiting room for failed messages.

        Nothing consumes this queue. When a message's expiration passes, the
        broker moves it back to the main queue, so workers never have to sleep.
        """
        retry_queue = f"{queue_name}.retry"
        self.channel.queue_declare(
            queue=retry_queue,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": queue_name,
            },
        )
        return retry_queue

    def _handle_failure(self, channel, method, properties, body, retry_queue, exc) -> None:
        headers = dict((properties and properties.headers) or {})
        retries_so_far = int(headers.get(RETRY_COUNT_HEADER, 0))

        if retries_so_far >= self.max_message_retries:
            print(f"Message failed after {retries_so_far} retries, giving up: {exc!r}")
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        headers[RETRY_COUNT_HEADER] = retries_so_far + 1
        retry_properties = copy.copy(properties) if properties else pika.BasicProperties()
        retry_properties.headers = headers
        retry_properties.delivery_mode = 2
        retry_properties.expiration = str(int(self.message_retry_delay * 1000))
        print(
            f"Message failed, retry {retries_so_far + 1}/{self.max_message_retries} "
            f"in {self.message_retry_delay:g}s: {exc!r}"
        )

        # Publish the copy before acking the original. A crash in between can
        # deliver the message twice, but the other order could lose it.
        channel.basic_publish(
            exchange="",
            routing_key=retry_queue,
            body=body,
            properties=retry_properties,
            mandatory=True,
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)

    def stop_consuming(self) -> None:
        if self.connection is not None and self.connection.is_open and self.channel is not None:
            self.connection.add_callback_threadsafe(self.channel.stop_consuming)

    def close(self) -> None:
        if self.connection is not None and self.connection.is_open:
            self.connection.close()
