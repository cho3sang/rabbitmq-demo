"""Runs against a real broker. Set RABBITMQ_INTEGRATION=1 to enable."""

import os
import unittest
import uuid
from unittest.mock import patch

from rabbitmq import RabbitMQ


@unittest.skipUnless(os.getenv("RABBITMQ_INTEGRATION"), "needs a running RabbitMQ broker")
class PoisonMessageIntegrationTest(unittest.TestCase):
    def test_worker_survives_bad_message_and_dead_letters_it(self) -> None:
        queue = f"it-{uuid.uuid4().hex}"
        dlq = f"{queue}.dlq"
        with patch.dict(
            os.environ,
            {"RABBITMQ_MESSAGE_RETRIES": "2", "RABBITMQ_MESSAGE_RETRY_DELAY": "0.2"},
        ):
            client = RabbitMQ()
        attempts = {}
        timed_out = []

        def handler(channel, method, properties, body):
            attempts[body] = attempts.get(body, 0) + 1
            if body == b"bad":
                if attempts[body] == 3:
                    client.connection.call_later(0.5, channel.stop_consuming)
                raise ValueError("cannot process")
            if body == b"flaky" and attempts[body] == 1:
                raise ConnectionError("temporary problem")

        def give_up():
            timed_out.append(True)
            client.channel.stop_consuming()

        try:
            for message in ("good-1", "bad", "flaky", "good-2"):
                client.publish(queue, message, dlq)
            client.connection.call_later(15, give_up)
            client.consume(queue, handler, dlq)

            self.assertFalse(timed_out)
            self.assertEqual(attempts, {b"good-1": 1, b"bad": 3, b"flaky": 2, b"good-2": 1})
            _, _, dead = client.channel.basic_get(dlq, auto_ack=True)
            self.assertEqual(dead, b"bad")
            self.assertIsNone(client.channel.basic_get(dlq, auto_ack=True)[0])
            self.assertIsNone(client.channel.basic_get(queue, auto_ack=True)[0])
        finally:
            for name in (queue, dlq, f"{queue}.retry"):
                client.channel.queue_delete(name)
            client.close()


if __name__ == "__main__":
    unittest.main()
