import json
import os
import time

import pika

from protocol import AgentMessage

RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/%2F?heartbeat=30")

Q_PLANNER = "queue.planner"
Q_CODER = "queue.coder"
Q_TESTER = "queue.tester"
Q_REPORT = "queue.report"
Q_REGISTRY = "queue.registry"          # worker heartbeats (service registry)
QUEUES = [Q_PLANNER, Q_CODER, Q_TESTER, Q_REPORT]


def get_connection(retries: int = 30, delay: float = 2.0) -> pika.BlockingConnection:
    for attempt in range(1, retries + 1):
        try:
            return pika.BlockingConnection(pika.URLParameters(RABBIT_URL))
        except pika.exceptions.AMQPConnectionError:
            print(f"[rabbit] not ready (attempt {attempt}/{retries}), retrying in {delay}s", flush=True)
            time.sleep(delay)
    raise RuntimeError("RabbitMQ unreachable")


def get_channel(conn: pika.BlockingConnection):
    ch = conn.channel()
    for q in QUEUES:
        ch.queue_declare(queue=q, durable=True)
    # heartbeats expire after 15s, so a dead worker disappears from the registry
    ch.queue_declare(queue=Q_REGISTRY, durable=False, arguments={"x-message-ttl": 15000})
    return ch


def publish(ch, queue: str, msg: AgentMessage) -> None:
    ch.basic_publish(
        exchange="",
        routing_key=queue,
        body=msg.model_dump_json(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )


def publish_json(ch, queue: str, data: dict) -> None:
    """Non-persistent publish, used for heartbeats."""
    ch.basic_publish(exchange="", routing_key=queue, body=json.dumps(data))