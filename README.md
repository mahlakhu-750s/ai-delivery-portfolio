# AI delivery portfolio

Two independent Python projects for incident triage and reliable event processing. The examples use synthetic incidents and data. Python 3.12 is the tested interpreter.

## 1. Incident triage and review agents

A classifier chooses one of three runbooks. A Python coordinator reads the selected runbook from a real MCP server over stdio. A second model call reviews the incident and guidance independently and can route the case to a human. Only the coordinator can call the read-only catalogue. Neither model executes shell commands or changes infrastructure.

Install dependencies in a virtual environment with `pip install -r requirements.txt`. Set `OPENAI_API_KEY` and `OPENAI_MODEL` for a compatible Chat Completions model that supports JSON output. A live run transmits the incident text to the provider and can incur charges.

```sh
python -m incident_agents.workflow example-1 "The age of unacknowledged queue messages is increasing." --db agent-state.sqlite
python -m incident_agents.evaluate --repeats 3 --db eval.sqlite
```

The workflow records stage names, timestamps and outputs in SQLite. Reuse the run ID and identical incident description to resume. Invalid model output, a provider failure or a missing runbook stops the workflow. A negative review withholds guidance. A crash or concurrent request can repeat a model call before its checkpoint is committed and can incur an additional charge. The first committed result is reused.

The live evaluation runs three labelled scenarios repeatedly and scores classification and review outcome. Its 90% threshold is a smoke-test setting. Evaluate with representative incidents and false-approval cases before using it for operational decisions. Inspect a failed run with `SELECT step,created,result FROM stages WHERE run=? ORDER BY rowid` using a bound run ID. Protect the database because review text may include incident details.

## 2. Ordered event processor

RabbitMQ delivers signed integer adjustments to per-stream counters. Every event contains a stream identifier, a positive sequence number starting at 1 and a delta. SQLite atomically commits both the ledger and the projected total before the consumer acknowledges delivery. Replays with matching content are idempotent. A conflicting event, invalid payload or gap is parked in a durable quorum queue for investigation. Publisher confirms precede the acknowledgement of a parked or replayed message. A crash can duplicate a parked message.

Run an isolated RabbitMQ 4 broker, set `AMQP_URL` for a dedicated vhost, and use a durable writable directory for the SQLite file. For an off-host broker use TLS and a scoped account with access to the two portfolio queues.

```sh
python -m event_processing.broker consume --db events.sqlite
# In a second terminal with the same AMQP_URL
printf '%s' '{"stream":"orders","seq":1,"delta":3}' | python -m event_processing.broker publish
```

Prefetch of one limits unacknowledged deliveries per consumer. Configure the broker's queue length, overflow policy and disk limits for the traffic budget. Operate one consumer and one durable projection database per deployment. Multiple replicas with separate databases would split the projection.

### Recovery and release checks

- For a sequence gap, inspect the dead queue reason and current stream sequence. Recover the missing predecessor first, then run `python -m event_processing.broker replay-one` to move the oldest parked event back. Inspect its outcome. A permanently malformed event needs producer correction.
- For broker or storage outages, monitor queue depth, oldest message age, dead queue growth, worker exits and disk space. Restart the worker against the same database after storage is healthy. Take consistent backups through SQLite's backup API and test restoration.
- Run `python -m unittest discover -v` from the repository root. The local suite starts an MCP subprocess and exercises both review outcomes, restart, duplicate suppression, sequence gaps and invalid inputs. It uses model fixtures and needs no provider key.
- The GitHub Actions workflow starts an isolated RabbitMQ service, sets `PORTFOLIO_BROKER_TEST=1`, runs the broker integration test, and builds the non-root container. To run the broker test locally, use a dedicated empty vhost and the same environment flag. Never point the test at an operational queue.
- Before deployment, validate the real model, broker, persistence, secrets, load and alerting in the target environment. A production rollout and on-call history are outside this portfolio's validation.
