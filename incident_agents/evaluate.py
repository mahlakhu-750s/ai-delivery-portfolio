"""Optional live evaluation. Reports each trial and exits nonzero below threshold."""
import argparse
import asyncio
import json
import uuid

import httpx
from .workflow import OpenAIModel, catalogue, open_state, run

CASES = [
    ("The p95 response time doubled while request volume remained stable.", "latency"),
    ("The age of unacknowledged queue messages keeps increasing.", "backlog"),
    ("The new model gave incorrect answers on the fixed regression set.", "quality"),
]


async def evaluate(repeats, db_path):
    db = open_state(db_path)
    passed = 0
    try:
        async with httpx.AsyncClient(timeout=30) as client, catalogue() as read:
            for trial in range(repeats):
                for description, expected in CASES:
                    ident = uuid.uuid4().hex
                    result = await run(db, ident, description, OpenAIModel(client), read)
                    match = result["category"] == expected and result["status"] == "recommended"
                    passed += int(match)
                    print(json.dumps({"trial":trial + 1,"run":ident,"expected":expected,
                                      "actual":result["category"],"status":result["status"],"pass":match}))
    finally:
        db.close()
    return passed / (len(CASES) * repeats)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, choices=range(1,11), default=3)
    parser.add_argument("--db", default="eval.sqlite")
    args = parser.parse_args()
    score = asyncio.run(evaluate(args.repeats,args.db))
    print(json.dumps({"pass_rate":score}))
    raise SystemExit(0 if score >= .9 else 1)
