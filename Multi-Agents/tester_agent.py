import json
import os
import subprocess
import sys
import tempfile

from base_agent import BaseAgent
from llm import USE_LLM, ask_json, sim_tests
from protocol import AgentMessage
from rabbit import Q_REPORT, Q_TESTER

SYSTEM = (
    "You are a QA engineer. Write pytest tests for the given function. "
    'Return JSON only: {"tests": "<full pytest file>"}. '
    "The file must start with `from solution import <function_name>`. Write 3 to 5 small test functions "
    "using plain assert, covering normal cases and the listed edge cases. Be careful that expected values are correct."
)


def run_pytest(code: str, tests: str, timeout: int = 30) -> dict:
    """Run tests in an isolated temp dir and subprocess. (Week 4: move into a throwaway container.)"""
    with tempfile.TemporaryDirectory() as tmp:
        with open(os.path.join(tmp, "solution.py"), "w", encoding="utf-8") as f:
            f.write(code)
        with open(os.path.join(tmp, "test_solution.py"), "w", encoding="utf-8") as f:
            f.write(tests)
        try:
            p = subprocess.run(
                [sys.executable, "-m", "pytest", "-q", "--no-header", "-p", "no:cacheprovider"],
                cwd=tmp, capture_output=True, text=True, timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return {"passed": False, "returncode": None, "output": f"timeout after {timeout}s"}
    # returncode 0 = all passed; 5 = no tests collected (counts as failure, never a false pass)
    return {"passed": p.returncode == 0, "returncode": p.returncode, "output": (p.stdout + p.stderr)[-4000:]}


class TesterAgent(BaseAgent):
    name = "tester"
    in_queue = Q_TESTER
    next_agent = "gateway"
    out_queue = Q_REPORT
    is_last = True

    def process(self, msg: AgentMessage) -> dict:
        plan, code = msg.payload["plan"], msg.payload["code"]
        fn = plan["function_name"]
        if USE_LLM:
            prompt = f"Function: {fn}\nPlan:\n{json.dumps(plan, indent=2)}\nCode:\n{code}"
            tests = ask_json(SYSTEM, prompt).get("tests", "")
            if "from solution import" not in tests:
                tests = f"from solution import {fn}\n" + tests
        else:
            tests = sim_tests(plan)
        report = run_pytest(code, tests)
        return {"tests": tests, "test_report": report, "passed": report["passed"]}


if __name__ == "__main__":
    TesterAgent().run()