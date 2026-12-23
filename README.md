# inventory-service-go

**English** | [Polski](README.pl.md)

> The inventory service of an online shop, written again in Go. It takes the place of the TypeScript original without a change anywhere else, and the two can run side by side as one service.

When an order is placed, somebody has to decide whether it gets its stock, also when fifty buyers want the last ten units, when Kafka delivers the order twice, or when the database restarts in the middle. In [ecommerce-order-platform](https://github.com/MichalSalek/ecommerce-order-platform) a NestJS service does that. This repository does the same job with the same events, tables, HTTP routes, metric names and environment variables.

How far "the same" goes is checked from the outside in [one-service-many-languages](https://github.com/MichalSalek/one-service-many-languages): one test suite that does not know which language it is talking to, and load tests that show what the difference costs.

Nothing here runs in production. It is a portfolio project, and coding agents wrote the code to my requirements; the tests below say what it can be trusted with.

## Where to look

| If you want to see... | Start here |
| --- | --- |
| How overselling is prevented | [reservation.go](internal/reservation/reservation.go) and [200 orders racing for 10 units](internal/integration/reservation_test.go) |
| Retries that hold up one partition and nothing else | [consumer.go](internal/messaging/consumer.go), [worker.go](internal/messaging/worker.go) and [the test with a stuck message and a second instance](internal/integration/messaging_test.go) |
| An event that leaves exactly when its change is committed | [outbox.go](internal/outbox/outbox.go), [relay.go](internal/outbox/relay.go) |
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

- **One transaction per order.** The message id, the lowered stock, the reservation and the answer are committed together or not at all. A repeated message finds its id and does nothing.
- **One conditional `UPDATE` per product**, `available >= quantity` in its `WHERE`. There is no read before the write, so there is no moment in which two buyers see the same last unit.
- **One goroutine per partition.** Orders are handled in parallel, the events of one order never overtake each other. A failing message waits in its own goroutine; the poll loop only pauses fetching for a partition whose queue has grown too long.
- **An outage is not a bad message.** While PostgreSQL is away, messages wait as long as it takes. A message that can never succeed goes to the dead-letter topic with the reason.
- **The relay publishes in insert order**, as soon as something is committed, under a PostgreSQL advisory lock, whichever instance holds it. The lock number is the one the TypeScript service uses, so a mixed pair still has one relay at work.

## Run it

Requirements: Docker with Compose. Go 1.27 for the tests.

```bash
make up                                          # the service with its own PostgreSQL and Kafka
curl http://localhost:3002/stock/brass-lamp      # {"sku":"brass-lamp","available":50}
make check                                       # formatting, vet, unit tests
make test                                        # everything, against a real PostgreSQL and Kafka
```

In place of the TypeScript service, with both repositories in one folder:

```bash
cd ../ecommerce-order-platform
docker compose -f docker-compose.yml -f ../inventory-service-go/compose.platform.yaml up --build --detach --wait
npm run demo
```

The demo of the platform places its orders, declines a card, lets a payment time out and sells 10 units to 50 buyers, and the trace of every accepted order crosses from Node.js to Go and back.

On Kubernetes the image takes the place of the original by a [rolling update](scripts/replace.sh), and the [platform workflow](.github/workflows/platform.yml) does that both ways while orders keep coming. The first run is [recorded](https://github.com/MichalSalek/one-service-many-languages/blob/main/results/2026-12-23-cluster.json): 658 orders, each confirmed and paid once.

## Decisions

- **The standard library where it is enough**: `net/http` for the routes, `log/slog` for logs, `encoding/json/v2` for events, `uuid`. Outside of it: `pgx`, `franz-go`, the Prometheus client and OpenTelemetry.
- **`encoding/json/v2`, not `encoding/json`.** Version 1 matches field names without regard to case, so it would accept messages the other services send to the dead-letter topic.
- **The balancers of librdkafka** (range, round robin) instead of this client's default. A consumer group takes only members that share one, and a TypeScript instance must be able to join.
- **No framework and no dependency injection container.** The parts are put together in one function that also decides the order of shutdown.

## Limits

- `PUT /stock` has no authentication, as in the original.
- There is an OpenAPI document at `/docs-json`, but no Swagger page.
- Traces have no spans for single SQL statements; the original gets them from Prisma.

## License

MIT
