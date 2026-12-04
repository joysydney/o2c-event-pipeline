import argparse
import json
import os
import sys

import pika

from app.broker import DLQ_NAME, EXCHANGE_NAME, declare_topology, get_rabbitmq_connection
from app.logging_config import setup_logging

logger = setup_logging("o2c.dlq_manager")

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://o2c_user:o2c_password@rabbitmq:5672/%2F",
)


def inspect_dlq(limit: int = 20) -> list[dict]:
    conn = get_rabbitmq_connection(RABBITMQ_URL)
    channel = conn.channel()
    declare_topology(channel)

    messages = []
    delivery_tags = []

    for _ in range(limit):
        method, props, body = channel.basic_get(queue=DLQ_NAME, auto_ack=False)
        if method is None:
            break
        delivery_tags.append(method.delivery_tag)
        headers = props.headers or {}
        messages.append(
            {
                "routing_key": method.routing_key,
                "message_id": props.message_id,
                "x_death": headers.get("x-death"),
                "raw_body": body.decode("utf-8", errors="replace"),
            }
        )

    # Requeue inspected messages so inspection is strictly non-destructive
    for tag in reversed(delivery_tags):
        channel.basic_nack(delivery_tag=tag, requeue=True)

    conn.close()
    return messages


def replay_dlq(max_messages: int = 10) -> int:
    conn = get_rabbitmq_connection(RABBITMQ_URL)
    channel = conn.channel()
    channel.confirm_delivery()
    declare_topology(channel)

    replayed = 0
    for _ in range(max_messages):
        method, props, body = channel.basic_get(queue=DLQ_NAME, auto_ack=False)
        if method is None:
            break

        try:
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict) or "event_type" not in payload:
                raise ValueError("Unrecoverable payload structure")

            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key=method.routing_key,
                body=body,
                properties=pika.BasicProperties(
                    message_id=props.message_id,
                    type=props.type,
                    content_type="application/json",
                    delivery_mode=2,
                ),
                mandatory=True,
            )
            channel.basic_ack(delivery_tag=method.delivery_tag)
            replayed += 1
            logger.info(
                "Replayed DLQ message back to main exchange",
                extra={"extra_fields": {"routing_key": method.routing_key}},
            )
        except Exception as exc:
            logger.error(
                "DLQ message failed validation during replay; retaining in DLQ",
                extra={"extra_fields": {"error": str(exc)}},
            )
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            break

    conn.close()
    return replayed


def main() -> None:
    parser = argparse.ArgumentParser(description="O2C Dead-Letter Queue Manager")
    parser.add_argument("action", choices=["inspect", "replay"])
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()

    if args.action == "inspect":
        items = inspect_dlq(limit=args.limit)
        print(json.dumps({"dlq_count": len(items), "messages": items}, indent=2, default=str))
    elif args.action == "replay":
        count = replay_dlq(max_messages=args.limit)
        print(json.dumps({"replayed_count": count}, indent=2))


if __name__ == "__main__":
    sys.exit(main())
