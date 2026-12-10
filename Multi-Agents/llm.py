"""Ollama client (JSON mode + retry) and an offline simulation fallback."""
import json
import os
import re

import requests

USE_LLM = os.getenv("USE_LLM", "1") == "1"
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")


def _parse_json(text: str) -> dict:
    text = text.strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text)
    return json.loads(text)


def ask_json(system: str, user: str, retries: int = 2) -> dict:
    """Call Ollama in JSON mode; retry if the output is not valid JSON."""
    last_err = None
    for _ in range(retries + 1):
        r = requests.post(
            f"{OLLAMA_URL}/api/chat",
            json={
                "model": OLLAMA_MODEL,
                "stream": False,
                "format": "json",
                "options": {"temperature": 0.2},
                "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                ],
            },
            timeout=600,
        )
        r.raise_for_status()
        try:
            return _parse_json(r.json()["message"]["content"])
        except json.JSONDecodeError as e:
            last_err = e
            user += "\n\nYour previous answer was not valid JSON. Return ONLY one valid JSON object."
    raise ValueError(f"LLM returned invalid JSON after {retries + 1} attempts: {last_err}")


# ---------- Offline simulation (USE_LLM=0) ----------

def sim_plan(goal: str) -> dict:
    if "palindrome" in goal.lower():
        return {
            "function_name": "is_palindrome",
            "description": "Return True if the string reads the same forwards and backwards, ignoring case and non-alphanumerics.",
            "steps": ["Normalize: lowercase, keep alphanumerics", "Compare with reversed string"],
            "edge_cases": ["empty string", "mixed case", "punctuation"],
        }
    return {
        "function_name": "solve",
        "description": goal,
        "steps": ["Implement the function", "Return the result"],
        "edge_cases": [],
    }


def sim_code(plan: dict) -> str:
    fn = plan["function_name"]
    if fn == "is_palindrome":
        return (
            "def is_palindrome(s: str) -> bool:\n"
            "    cleaned = ''.join(c.lower() for c in s if c.isalnum())\n"
            "    return cleaned == cleaned[::-1]\n"
        )
    return f"def {fn}(*args):\n    return args\n"


def sim_tests(plan: dict) -> str:
    fn = plan["function_name"]
    if fn == "is_palindrome":
        return (
            "from solution import is_palindrome\n\n"
            "def test_true():\n    assert is_palindrome('A man, a plan, a canal: Panama')\n\n"
            "def test_false():\n    assert not is_palindrome('hello')\n\n"
            "def test_empty():\n    assert is_palindrome('')\n"
        )
    return f"from solution import {fn}\n\ndef test_callable():\n    assert callable({fn})\n"