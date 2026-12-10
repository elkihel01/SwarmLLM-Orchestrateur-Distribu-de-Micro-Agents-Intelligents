"""FastAPI gateway: POST /tasks submits a goal, GET /tasks/{id} returns state, history and result."""
import threading
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from protocol import AgentMessage, now
from rabbit import Q_PLANNER, Q_REPORT, get_channel, get_connection, publish

TASKS: dict[str, dict] = {}


def collector() -> None:
    """Consume final messages from queue.report and store them."""
    conn = get_connection()
    ch = get_channel(conn)

    def on_msg(ch, method, props, body):
        msg = AgentMessage.model_validate_json(body)
        TASKS[msg.task_id] = {
            "task_id": msg.task_id,
            "status": msg.status,
            "payload": msg.payload,
            "history": msg.history,
            "finished_at": now(),
        }
        ch.basic_ack(method.delivery_tag)

    ch.basic_consume(queue=Q_REPORT, on_message_callback=on_msg)
    ch.start_consuming()


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=collector, daemon=True).start()
    yield


app = FastAPI(title="SwarmLLM gateway", lifespan=lifespan)


class TaskIn(BaseModel):
    goal: str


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