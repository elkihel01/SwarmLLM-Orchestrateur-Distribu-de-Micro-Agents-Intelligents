"""Gateway: tasks API + service registry built from worker heartbeats."""
import json
import threading
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from protocol import AgentMessage, now
from rabbit import Q_PLANNER, Q_REGISTRY, Q_REPORT, get_channel, get_connection, publish

TASKS: dict[str, dict] = {}
WORKERS: dict[str, dict] = {}
ALIVE_SECONDS = 15


def collector() -> None:
    """Consume final results and worker heartbeats. Reconnects if RabbitMQ drops."""
    while True:
        try:
            conn = get_connection()
            ch = get_channel(conn)

            def on_report(ch, method, props, body):
                msg = AgentMessage.model_validate_json(body)
                TASKS[msg.task_id] = {          # keyed by task_id -> duplicate deliveries are harmless
                    "task_id": msg.task_id, "status": msg.status, "payload": msg.payload,
                    "history": msg.history, "attempts": msg.attempts, "finished_at": now(),
                }
                ch.basic_ack(method.delivery_tag)

            def on_beat(ch, method, props, body):
                b = json.loads(body)
                b["seen"] = time.time()
                WORKERS[f"{b['agent']}@{b['host']}"] = b

            ch.basic_consume(queue=Q_REPORT, on_message_callback=on_report)
            ch.basic_consume(queue=Q_REGISTRY, on_message_callback=on_beat, auto_ack=True)
            ch.start_consuming()
        except Exception as e:
            print(f"[gateway] collector error: {e}, reconnecting in 3s", flush=True)
            time.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=collector, daemon=True).start()
    yield


app = FastAPI(title="SwarmLLM gateway", lifespan=lifespan)


class TaskIn(BaseModel):
    goal: str


@app.get("/health")
def health():
    alive = sum(1 for w in WORKERS.values() if time.time() - w["seen"] < ALIVE_SECONDS)
    return {"status": "ok", "workers_alive": alive}


@app.get("/workers")
def workers():
    out = []
    for w in WORKERS.values():
        age = time.time() - w["seen"]
        out.append({**w, "alive": age < ALIVE_SECONDS, "last_seen_s_ago": round(age, 1)})
    return sorted(out, key=lambda w: (w["agent"], w["host"]))


@app.post("/tasks", status_code=202)
def create_task(body: TaskIn):
    task_id = str(uuid.uuid4())
    msg = AgentMessage(task_id=task_id, sender="gateway", receiver="planner",
                       status="pending", payload={"goal": body.goal})
    TASKS[task_id] = {"task_id": task_id, "status": "pending", "payload": msg.payload, "history": []}
    conn = get_connection()
    try:
        publish(get_channel(conn), Q_PLANNER, msg)
    finally:
        conn.close()
    return {"task_id": task_id, "status": "pending"}


@app.get("/tasks/{task_id}")
def get_task(task_id: str):
    if task_id not in TASKS:
        raise HTTPException(404, "unknown task")
    return TASKS[task_id]