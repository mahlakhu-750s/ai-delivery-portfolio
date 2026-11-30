import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from incident_agents.workflow import Decision, Review, catalogue, open_state, run
from event_processing.store import InvalidEvent, SequenceGap, apply, open_store


class FixtureModel:
    def __init__(self, category="latency", approve=True, fail_once=False):
        self.category,self.approve,self.fail_once=category,approve,fail_once
        self.calls=[]

    async def decide(self, instruction, payload, schema):
        self.calls.append(schema)
        if schema is Decision:
            return Decision(category=self.category)
        if self.fail_once:
            self.fail_once=False
            raise TimeoutError("fixture")
        return Review(approved=self.approve,rationale="Fixture verdict")


class AgentTests(unittest.IsolatedAsyncioTestCase):
    async def test_mcp_and_evaluation_paths(self):
        async with catalogue() as read:
            for category in ("latency","backlog","quality"):
                for approve in (True,False):
                    with self.subTest(category=category,approve=approve):
                        db=open_state(":memory:")
                        try:
                            out=await run(db,"example",category,FixtureModel(category,approve),read)
                            self.assertEqual(out["status"],"recommended" if approve else "human_review")
                            self.assertEqual(bool(out["guidance"]),approve)
                        finally:
                            db.close()
            with self.assertRaises(RuntimeError):
                await read("../secrets")

    async def test_restart_after_review_timeout(self):
        async def read(category):
            return "Runbook"
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"state"
            db=open_state(path)
            model=FixtureModel(fail_once=True)
            with self.assertRaises(TimeoutError):
                await run(db,"one","slow",model,read)
            db.close()
            db=open_state(path)
            try:
                await run(db,"one","slow",model,read)
                await run(db,"one","slow",model,read)
                self.assertEqual(model.calls,[Decision,Review,Review])
                with self.assertRaises(ValueError):
                    await run(db,"one","other incident",model,read)
            finally:
                db.close()


class EventTests(unittest.TestCase):
    def setUp(self):
        self.db=open_store(":memory:")
        self.addCleanup(self.db.close)

    def event(self,seq,delta=3):
        return apply(self.db,json.dumps({"seq":seq,"delta":delta,"stream":"a"}).encode())

    def test_ordering_and_replay(self):
        with self.assertRaises(SequenceGap):
            self.event(2)
        self.assertEqual(self.event(1),"applied")
        self.assertEqual(self.event(1),"duplicate")
        with self.assertRaises(InvalidEvent):
            self.event(1,4)
        self.event(2)
        self.assertEqual(self.db.execute("SELECT seq,total FROM totals").fetchone(),(2,6))

    def test_invalid_inputs(self):
        for body in (b"null",b"x"*8193,b"bad",b'{"seq":true,"delta":1,"stream":"a"}'):
            with self.subTest(body=body[:20]),self.assertRaises(InvalidEvent):
                apply(self.db,body)
        self.assertEqual(self.db.execute("SELECT count(*) FROM totals").fetchone()[0],0)
