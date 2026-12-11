# kafka-taskflow: real-time ATC alerts on a Kafka task queue

A fault-tolerant task queue in Go on Apache Kafka. It pulls live ADS-B aircraft positions for the airspace around LAX, processes each one as a task, and raises an alert when an aircraft squawks an emergency code (7500, 7600 or 7700). A live web dashboard shows every topic as messages arrive.

The point of the project is the queue itself. It uses consumer groups across partitions, commits offsets only after work succeeds, retries with exponential backoff, sends tasks to a dead-letter queue once they run out of attempts, and publishes a status event on every task state change.

Developers: Camden Mann and Roan Morgan.

## How it works

```
 adsb.lol API ──► producer ──► [tasks] ──► worker (×N, one consumer group)
                                  ▲            │
                                  │            ├──► [results]      processed aircraft
                          retry-handler        ├──► [alerts]       emergency squawks
                                  ▲            ├──► [task-status]  RUNNING / COMPLETED / RETRYING / DEADLETTERED
                                  └─[retries]◄─┤
                                               └──► [dead-letter]  out of retries or unreadable payload

                    monitor ──► reads every topic, serves the dashboard at http://localhost:8080
```

- **producer** polls the [adsb.lol API](https://api.adsb.lol/docs) for aircraft within 15 nm of LAX. It wraps each aircraft in a task and publishes it to `tasks`, keyed by the aircraft's hex code, so updates for one aircraft land on the same partition in order.
- **worker** consumes `tasks` in the `aircraft-workers` group. `tasks` has 3 partitions, so up to three workers share the load. Each worker validates the aircraft and publishes the outcome: a result, plus an alert for an emergency squawk. Invalid data goes to `retries` with a backoff time of 1s, 2s, then 4s. If it still fails after 3 retries (4 tries in all), it goes to `dead-letter`, as does a payload that can't be decoded as an aircraft. A task whose envelope can't be decoded at all is logged and skipped.
- **retry-handler** consumes `retries`, waits until the task's `retry_at`, increments `attempts` and puts the task back on `tasks`.
- **monitor** subscribes to every topic and streams the messages to a browser dashboard over Server-Sent Events.

### Delivery guarantees

- **At-least-once processing.** A worker commits a message's offset only after every publish for that message has succeeded. If a publish fails, the worker retries the same message; it never moves on to the next one, because a commit in Kafka covers every earlier offset and would silently drop the failed message. If a worker crashes mid-task, the uncommitted message goes to another worker in the group.
- **Producers wait for all in-sync replicas** (`acks=all`) before treating a publish as done.

### Known limitations

- **Idempotency is in memory, per worker.** A worker skips an aircraft position (hex code plus observation time) it has already completed. That record lives in a map inside one worker process. It is lost when the worker restarts and isn't shared between workers, so after a crash or a partition rebalance a redelivered task can produce duplicate results, alerts and status events. A durable store, such as a compacted Kafka topic or Redis, would fix this.
- **Redelivered tasks can be published twice.** At-least-once means a task retried after a partial publish, for example when the alert succeeded but the result failed, publishes its earlier messages again.
- **The retry handler skips failed messages.** When republishing to `tasks` fails, it logs the error and fetches the next message, so a later commit can drop the failed task.
- **A failing publish blocks its partition.** The worker retries the same message every second with no cap, so a persistent publish failure, such as a missing topic, stalls that partition until it clears. A message that can never be published or serialized is logged and dropped rather than retried.
- **Single broker.** The Docker setup runs one KRaft node (broker and controller) with replication factor 1. That's fine for local development, but it isn't fault tolerant at the broker level. Surviving a controller outage needs a 3-controller quorum.

## Running it

Prerequisites: Docker and Go 1.26.1 or later.

```sh
make up        # start Kafka (KRaft) in Docker and create the topics
make topics    # optional: re-create or verify the topics (safe to re-run)
```

Then start each process in its own terminal:

```sh
make producer  # live ADS-B -> tasks
make worker    # run up to 3, one per terminal, to share the 3 task partitions
make retry     # retry handler
make monitor   # dashboard at http://localhost:8080
```

### Demo the alert and retry paths

```sh
make inject-emergency  # a 7700 squawk -> shows up on alerts
make inject-bad        # latitude 200.5 -> retries with backoff, then dead-letter
```

You can also tail a topic directly: `make watch-status`, `watch-results`, `watch-alerts` or `watch-dlq`.

`make down` stops Kafka.

### Tests

```sh
go test ./...
```

## Project layout

```
.
├── cmd/
│   ├── producer/        # ADS-B ingest -> tasks topic
│   ├── worker/          # task processor (consumer group member)
│   ├── retry-handler/   # retries -> tasks after backoff
│   ├── monitor/         # dashboard server: Kafka -> SSE -> browser
│   ├── testproducer/    # publishes one test task
│   └── testconsumer/    # slow consumer for testing commit-after-work on a crash
├── inject/              # publishes a single emergency task
├── internal/
│   ├── adsb/            # ADS-B record model
│   ├── task/            # Task, Aircraft, status events, alerts, results, dead letters
│   ├── queue/           # kafka-go producer/consumer wrappers and topic names
│   ├── worker/          # worker loop: validate, route, commit on success
│   ├── retry/           # retry handler and exponential backoff
│   └── monitor/         # fan-out hub with per-topic history for the dashboard
├── web/monitor/         # dashboard front end
├── data/                # sample ADS-B snapshot from around LAX
├── scripts/
│   └── create-topics.sh # creates the six topics with their partition counts
├── deployments/
│   └── docker-compose.yml
├── Makefile
└── go.mod
```

Topics: `tasks` (3 partitions), `retries`, `results`, `alerts`, `task-status` and `dead-letter` (1 partition each).

## Credits

**Roan Morgan** built the ADS-B ingest producer (`cmd/producer`, `internal/adsb`), the sample dataset (`data/sample-adsb.ndjson`) and the live ATC web dashboard (`cmd/monitor`, `internal/monitor`, `web/monitor`).

**Camden Mann** built the task model, the Kafka queue layer, the worker, the retry handler and backoff, the topic and broker setup, and the Makefile.
