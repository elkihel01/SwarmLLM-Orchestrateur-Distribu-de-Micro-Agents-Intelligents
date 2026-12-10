import json

from base_agent import BaseAgent
from llm import USE_LLM, ask_json, sim_code
from protocol import AgentMessage
from rabbit import Q_CODER, Q_TESTER

SYSTEM = (
    "You are a Python developer. Implement the plan as a single module. "
    'Return JSON only: {"code": "<full python source>"}. '
    "Use only the standard library. The module must define the function named in the plan. No tests, no prints."
)


class CoderAgent(BaseAgent):
    name = "coder"
    in_queue = Q_CODER
    next_agent = "tester"
    out_queue = Q_TESTER

    def process(self, msg: AgentMessage) -> dict:
        plan = msg.payload["plan"]
        fn = plan["function_name"]
        if not USE_LLM:
            return {"code": sim_code(plan)}
        prompt = f"Goal: {msg.payload['goal']}\nPlan:\n{json.dumps(plan, indent=2)}"
        for _ in range(3):
            code = ask_json(SYSTEM, prompt).get("code", "")
            if f"def {fn}" in code:
                return {"code": code}
            prompt += f"\n\nYour code must define `def {fn}(...)`. Try again."
        raise ValueError(f"LLM never produced a function named {fn}")


if __name__ == "__main__":
    CoderAgent().run()