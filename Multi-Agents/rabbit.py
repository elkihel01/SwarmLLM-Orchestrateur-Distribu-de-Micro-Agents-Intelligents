import os

import pika

from protocol import AgentMessage

RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/%2F?heartbeat=600")

Q_PLANNER = "queue.planner"
Q_CODER = "queue.coder"
Q_TESTER = "queue.tester"
Q_REPORT = "queue.report"
QUEUES = [Q_PLANNER, Q_CODER, Q_TESTER, Q_REPORT]


def get_connection() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.URLParameters(RABBIT_URL))


def get_channel(conn: pika.BlockingConnection):
    ch = conn.channel()
    for q in QUEUES:
        ch.queue_declare(queue=q, durable=True)
    return ch


def publish(ch, queue: str, msg: AgentMessage) -> None:
    ch.basic_publish(
        exchange="",
        routing_key=queue,
        body=msg.model_dump_json(),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )