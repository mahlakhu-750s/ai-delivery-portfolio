"""RabbitMQ adapter with publisher confirms and manual acknowledgement."""
import argparse
import json
import os
import sys
import time

import pika
from .store import InvalidEvent, SequenceGap, apply, open_store

QUEUE = "portfolio.events"
DEAD = "portfolio.dead"


def connect():
    params = pika.URLParameters(os.environ["AMQP_URL"])
    params.blocked_connection_timeout = 30
    params.socket_timeout = 10
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    for queue in [QUEUE, DEAD]:
        ch.queue_declare(queue=queue, durable=True, arguments={"x-queue-type":"quorum"})
    ch.confirm_delivery()
    ch.basic_qos(prefetch_count=1)
    return conn, ch


def publish(ch, target, body, headers=None):
    ch.basic_publish("",target,body,mandatory=True,
                     properties=pika.BasicProperties(delivery_mode=2,content_type="application/json",headers=headers or {}))


def handle(ch, method, props, body, db):
    try:
        result=apply(db,body)
    except (InvalidEvent, SequenceGap) as exc:
        publish(ch, DEAD, body, {"reason":str(exc)})
        result="parked"
    ch.basic_ack(method.delivery_tag)
    print(json.dumps({"outcome":result}),flush=True)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("action", choices=["consume","publish","replay-one"])
    parser.add_argument("--db", default="events.sqlite")
    args=parser.parse_args()
    if args.action!="consume":
        conn,ch=connect()
        try:
            if args.action=="publish":
                body = sys.stdin.buffer.read(8193)
                if len(body) > 8192:
                    parser.error("Event exceeds 8192 bytes")
                publish(ch, QUEUE, body)
            else:
                method,props,body=ch.basic_get(DEAD,auto_ack=False)
                if method:
                    publish(ch,QUEUE,body)
                    ch.basic_ack(method.delivery_tag)
        finally:
            conn.close()
        return
    db=open_store(args.db)
    try:
        while True:
            conn=None
            try:
                conn,ch=connect()
                ch.basic_consume(QUEUE,lambda c,m,p,b:handle(c,m,p,b,db))
                ch.start_consuming()
            except pika.exceptions.AMQPConnectionError:
                print("Broker connection lost; retrying",file=sys.stderr)
                time.sleep(3)
            finally:
                if conn and conn.is_open:
                    conn.close()
    finally:
        db.close()


if __name__=="__main__":
    main()
