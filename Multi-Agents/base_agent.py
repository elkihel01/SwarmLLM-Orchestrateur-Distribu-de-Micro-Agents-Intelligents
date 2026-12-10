"""Fault-tolerant agent.

- Message is acked only AFTER the result is published -> if the worker dies, RabbitMQ redelivers it.
- A redelivered message increments `attempts`; after MAX_ATTEMPTS crashes it is reported as failed.
- A heartbeat is published every 5s (service registry) and a health file is touched (Docker healthcheck).
"""
import os
import socket
import threading
import time

from protocol import AgentMessage, now
from rabbit import Q_REGISTRY, Q_REPORT, get_channel, get_connection, publish, publish_json

HOST = socket.gethostname()                       # = container id in Docker
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
SLOW_AGENT = os.getenv("SLOW_AGENT", "")          # demo only: agent that sleeps so you can kill it
SLOW_SECONDS = float(os.getenv("SLOW_SECONDS", "0"))
HEALTH_FILE = "/tmp/healthy"
BEAT_EVERY = 5


class BaseAgent:
    name: str = "base"
    in_queue: str = ""
    next_agent: str = "gateway"
    out_queue: str = Q_REPORT
    is_last: bool = False
    current_task = None

    def process(self, msg: AgentMessage) -> dict:
        raise NotImplementedError

    # ---------- lifecycle ----------
    def run(self) -> None:
        self.conn = get_connection()
        self.ch = get_channel(self.conn)
        self.ch.basic_qos(prefetch_count=1)
        self.ch.basic_consume(queue=self.in_queue, on_message_callback=self._on_message)
        self._beat()
        print(f"[{self.name}@{HOST}] waiting on {self.in_queue} ...", flush=True)
        self.ch.start_consuming()

    def _beat(self) -> None:
        """Runs on the connection thread: registry heartbeat + health file."""
        publish_json(self.ch, Q_REGISTRY, {
            "agent": self.name,
            "host": HOST,
            "state": "busy" if self.current_task else "idle",
            "task_id": self.current_task,
        })
        try:
            with open(HEALTH_FILE, "w") as f:
                f.write(str(time.time()))
        except OSError:
            pass
        self.conn.call_later(BEAT_EVERY, self._beat)

    # ---------- message handling ----------
    def _on_message(self, ch, method, props, body):
        # LLM work runs in a thread so the connection keeps sending heartbeats.
        threading.Thread(target=self._work, args=(ch, method, body), daemon=True).start()

    def _send_and_ack(self, ch, method, target: str, msg: AgentMessage) -> None:
        def finish():
            publish(ch, target, msg)             # 1) publish result
            ch.basic_ack(method.delivery_tag)    # 2) only then ack
            print(f"[{self.name}@{HOST}] task={msg.task_id} -> {target} ({msg.status})", flush=True)
        self.conn.add_callback_threadsafe(finish)

    def _work(self, ch, method, body):
        try:
            msg = AgentMessage.model_validate_json(body)
        except Exception as e:
            print(f"[{self.name}] invalid message dropped: {e}", flush=True)
            self.conn.add_callback_threadsafe(lambda: ch.basic_nack(method.delivery_tag, requeue=False))
            return

        # ---- crash recovery: a previous worker received this message and never acked it ----
        if method.redelivered:
            msg.attempts += 1
            msg.history.append({"agent": self.name, "event": "redelivered", "attempt": msg.attempts,
                                "taken_over_by": HOST, "timestamp": now()})
            print(f"[{self.name}@{HOST}] REDELIVERED task={msg.task_id} (crash #{msg.attempts})", flush=True)
            if msg.attempts >= MAX_ATTEMPTS:
                msg.status = "failed"
                msg.sender = self.name  # type: ignore[assignment]
                msg.receiver = "gateway"
                msg.payload["error"] = f"{self.name}: gave up after {msg.attempts} crashed deliveries"
                target = Q_REPORT
            else:
                target = self.in_queue          # persist the counter, then a worker retries it
            self._send_and_ack(ch, method, target, msg)
            return

        print(f"[{self.name}@{HOST}] received task={msg.task_id}", flush=True)
        self.current_task = msg.task_id
        t0 = time.time()
        entry = {"agent": self.name, "worker": HOST, "timestamp": now()}
        try:
            if self.name == SLOW_AGENT and SLOW_SECONDS:
                time.sleep(SLOW_SECONDS)         # demo window to kill this container
            output = self.process(msg)
            msg.payload.update(output)
            entry.update(duration_s=round(time.time() - t0, 2), output=output)
            msg.status = "done" if self.is_last else "in_progress"
            msg.receiver = self.next_agent
            target = self.out_queue
        except Exception as e:
            print(f"[{self.name}] ERROR: {e}", flush=True)
            entry.update(duration_s=round(time.time() - t0, 2), error=str(e))
            msg.status = "failed"
            msg.receiver = "gateway"
            msg.payload["error"] = f"{self.name}: {e}"
            target = Q_REPORT
        finally:
            self.current_task = None
        msg.history.append(entry)
        msg.sender = self.name  # type: ignore[assignment]
        self._send_and_ack(ch, method, target, msg)