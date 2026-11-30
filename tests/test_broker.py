import os
import unittest
import uuid
import json


@unittest.skipUnless(os.getenv("PORTFOLIO_BROKER_TEST")=="1","requires isolated RabbitMQ")
class BrokerTest(unittest.TestCase):
    def test_park_then_replay(self):
        from event_processing.broker import connect, publish, handle, QUEUE, DEAD
        from event_processing.store import open_store
        db=open_store(":memory:")
        self.addCleanup(db.close)
        conn,ch=connect()
        self.addCleanup(conn.close)
        stream=uuid.uuid4().hex
        def send(seq):
            publish(ch,QUEUE,json.dumps(dict(stream=stream,seq=seq,delta=1)).encode())
        def receive():
            method,props,body=ch.basic_get(QUEUE)
            self.assertIsNotNone(method)
            handle(ch,method,props,body,db)
        send(2)
        receive()
        method,props,body=ch.basic_get(DEAD)
        self.assertEqual(props.headers["reason"],"missing predecessor")
        send(1)
        receive()
        publish(ch,QUEUE,body)
        ch.basic_ack(method.delivery_tag)
        receive()
        self.assertEqual(db.execute("SELECT total FROM totals").fetchone()[0],2)
