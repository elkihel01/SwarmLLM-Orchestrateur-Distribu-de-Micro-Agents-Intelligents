"""Reusable agent: consume -> process (in a thread) -> publish to next queue -> ack."""
import threading
import time

from protocol import AgentMessage, now
from rabbit import Q_REPORT, get_channel, get_connection, publish


class BaseAgent:
    name: str = "base"
    in_queue: str = ""
    next_agent: str = "gateway"
    out_queue: str = Q_REPORT
    is_last: bool = False

    def process(self, msg: AgentMessage) -> dict:
        """Return a dict that is merged into msg.payload."""
        raise NotImplementedError

    def run(self) -> None:
        self.conn = get_connection()
        ch = get_channel(self.conn)
        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=self.in_queue, on_message_callback=self._on_message)
        print(f"[{self.name}] waiting on {self.in_queue} ...", flush=True)
        ch.start_consuming()

    def _on_message(self, ch, method, props, body):
        # Slow LLM work runs in a thread so the connection keeps answering heartbeats.
        threading.Thread(target=self._work, args=(ch, method, body), daemon=True).start()

    def _work(self, ch, method, body):
        try:
            msg = AgentMessage.model_validate_json(body)
        except Exception as e:
            print(f"[{self.name}] invalid message dropped: {e}", flush=True)
            self.conn.add_callback_threadsafe(lambda: ch.basic_nack(method.delivery_tag, requeue=False))
            return

        print(f"[{self.name}] received task={msg.task_id}", flush=True)
        t0 = time.time()
        entry = {"agent": self.name, "timestamp": now()}
        try:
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
        msg.history.append(entry)
        msg.sender = self.name  # type: ignore[assignment]

        def finish():
            publish(ch, target, msg)
            ch.basic_ack(method.delivery_tag)
            print(f"[{self.name}] task={msg.task_id} -> {target} ({msg.status}, {entry['duration_s']}s)", flush=True)

        self.conn.add_callback_threadsafe(finish)