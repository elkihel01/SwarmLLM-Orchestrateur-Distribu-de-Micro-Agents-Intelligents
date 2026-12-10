from base_agent import BaseAgent
from llm import USE_LLM, ask_json, sim_plan
from protocol import AgentMessage, Plan
from rabbit import Q_CODER, Q_PLANNER

SYSTEM = (
    "You are a software planner. Break the user's goal into a plan for ONE Python function. "
    'Return JSON only with keys: "function_name" (snake_case), "description" (string), '
    '"steps" (list of short strings), "edge_cases" (list of strings).'
)


class PlannerAgent(BaseAgent):
    name = "planner"
    in_queue = Q_PLANNER
    next_agent = "coder"
    out_queue = Q_CODER

    def process(self, msg: AgentMessage) -> dict:
        goal = msg.payload["goal"]
        raw = ask_json(SYSTEM, goal) if USE_LLM else sim_plan(goal)
        return {"plan": Plan.model_validate(raw).model_dump()}


if __name__ == "__main__":
    PlannerAgent().run()