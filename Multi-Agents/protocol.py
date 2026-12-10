"""Standard message protocol shared by every component."""
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, Field

AgentName = Literal["gateway", "planner", "coder", "tester"]
Status = Literal["pending", "in_progress", "done", "failed"]


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


class AgentMessage(BaseModel):
    message_id: str = Field(default_factory=lambda: str(uuid4()))
    task_id: str
    sender: AgentName
    receiver: AgentName
    status: Status
    payload: dict[str, Any] = Field(default_factory=dict)
    history: list[dict[str, Any]] = Field(default_factory=list)
    attempts: int = 0          # number of crashed deliveries so far
    timestamp: str = Field(default_factory=now)
    schema_version: str = "1.0"


class Plan(BaseModel):
    function_name: str
    description: str
    steps: list[str]
    edge_cases: list[str] = Field(default_factory=list)