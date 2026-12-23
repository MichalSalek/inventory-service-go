# inventory-service-go

**English** | [Polski](README.pl.md)

> The inventory service of an online shop, written again in Go. It takes the place of the TypeScript original without a change anywhere else, and both can run at the same time and share the work.

When an order is placed, the shop has to decide whether it gets its stock, also when fifty buyers want the last ten units, when Kafka delivers the order twice, or when the database restarts in the middle. In [ecommerce-order-platform](https://github.com/MichalSalek/ecommerce-order-platform) a NestJS service does that. This repository does the same job with the same events, tables, HTTP routes, metric names and environment variables.

**What came out** of the comparison with the original, in [one-service-many-languages](https://github.com/MichalSalek/one-service-many-languages):

- One test suite, which does not know the language of the service, passes on both.
- The Go version handles almost four times as many orders a second, with a third of the CPU time per order and a fifth of the memory.
- On Kubernetes it replaced the original and gave the place back while 658 orders were placed. Each was confirmed and paid once ([raw result](https://github.com/MichalSalek/one-service-many-languages/blob/main/results/2026-12-23-cluster.json)).

It is a portfolio project and runs nowhere in production. Coding agents wrote the code to my requirements; the tests listed below show what has been verified.

## Where to look

| If you want to see... | Start here |
| --- | --- |
| How overselling is prevented | [reservation.go](internal/reservation/reservation.go) and [200 orders racing for 10 units](internal/integration/reservation_test.go) |
| Retries that hold up one partition and nothing else | [consumer.go](internal/messaging/consumer.go), [worker.go](internal/messaging/worker.go) and [the test with a stuck message and a second instance](internal/integration/messaging_test.go) |
| An event that is published only if its change was committed | [outbox.go](internal/outbox/outbox.go), [relay.go](internal/outbox/relay.go) |
| How strict the service is about messages | [parse.go](internal/contract/parse.go) and [what it accepts and refuses](internal/contract/parse_test.go) |
| Starting and stopping in the right order | [service.go](internal/service/service.go) |

## How it works

```mermaid
flowchart LR
    K1[[orders.events.v1<br/>6 partitions]] --> P[poll loop]
    P --> W1[worker, partition 0]
    P --> W2[worker, partition 1]
    P --> W3[worker, ...]
    W1 & W2 & W3 -->|one transaction:<br/>inbox, stock, reservation, outbox| DB[(PostgreSQL)]
    DB --> R[relay]
    R --> K2[[inventory.events.v1]]
```

- **One transaction per order.** The message id (the inbox), the lowered stock, the reservation and the answer waiting to be sent (the outbox) are committed together or not at all. A repeated message finds its id and does nothing.
- **One conditional `UPDATE` per product**, with `available >= quantity` in its `WHERE`. There is no read before the write, so there is no moment in which two buyers see the same last unit.
- **One goroutine per partition.** The key of a message is the order id, so the events of one order share a partition and are handled in turn. A message that failed waits in the goroutine of its partition, and the other partitions carry on. If the queue of a partition grows too long, the poll loop stops fetching for it.
- **A database outage and a broken message are handled differently.** While PostgreSQL is away, messages wait until it is back. A message that can never succeed goes to the dead-letter topic with the reason.
- **A relay publishes the stored events**, right after the commit and in the order they were written. Only the instance that holds a PostgreSQL advisory lock publishes. The number of the lock is the one the TypeScript service uses, so when both versions run, still only one instance publishes. After a crash an event can go out twice, and the inbox of the receiver drops the copy.

## Run it

You need Docker with Compose. The tests also need Go 1.27, and the demo of the platform needs Node.js 24.

```bash
make up                                          # the service with its own PostgreSQL and Kafka
curl http://localhost:3002/stock/brass-lamp      # {"sku":"brass-lamp","available":50}
make check                                       # formatting, vet, unit tests
make test                                        # everything, against a real PostgreSQL and Kafka
```

To run the whole platform with this service in place of the TypeScript one, put both repositories in one folder. Stop the service first, because both use port 3002:

```bash
docker compose down
cd ../ecommerce-order-platform
docker compose -f docker-compose.yml -f ../inventory-service-go/compose.platform.yaml up --build --detach --wait
npm run demo
```

The demo of the platform places its orders, declines a card, lets a payment time out and sells 10 units to 50 buyers, and the trace of every accepted order crosses from Node.js to Go and back.

On Kubernetes a [rolling update](scripts/replace.sh) is enough. A [CI workflow](.github/workflows/platform.yml) swaps the service there and back while orders keep coming.

## Layout

| Folder | What is inside |
| --- | --- |
| `cmd/inventory` | the program and its commands `migrate` and `healthcheck` |
| `internal/contract` | the messages and the rules for accepting them |
| `internal/messaging` | Kafka: consumer, retries, producer |
| `internal/reservation` | the decision about the stock |
| `internal/outbox` | inbox, outbox and the relay |
| `internal/postgres` | connection, transactions, migrations |
| `internal/httpapi`, `internal/telemetry` | HTTP routes; metrics and traces |
| `internal/integration` | tests against a real PostgreSQL and Kafka |

## Decisions

- **The standard library where it is enough**: `net/http` for the routes, `log/slog` for logs, `encoding/json/v2` for events, `uuid`. Outside of it: `pgx`, `franz-go`, the Prometheus client and OpenTelemetry.
- **`encoding/json/v2`, not `encoding/json`.** Version 1 matches field names without regard to case, so it would accept messages the other services send to the dead-letter topic.
- **Partitions are divided as in librdkafka** (range, round robin), the library under the TypeScript service, and not as franz-go does it by default. Kafka lets an instance join a group only if they have a strategy in common.
- **No framework and no dependency injection container.** The parts are put together in one function that also decides the order of shutdown.

## Limits

- `PUT /stock` has no authentication, as in the original.
- There is an OpenAPI document at `/docs-json`, but no Swagger page.
- Traces have no spans for single SQL statements; the original gets them from Prisma.

## License

MIT
