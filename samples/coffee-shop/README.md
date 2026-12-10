# Coffee shop: a multi-language PolyTransit sample

Order a drink and watch it flow through five services written in four languages, all talking only through
contract-validated messages. It exercises every SDK, pub/sub fan-out, and contract rejection.

```
            POST /orders
                 |
        +--------v---------+  coffee.order-placed    +------------------+
        |  order-service   |------------------------>| payment-service  |
        |  .NET            |<------------------------|  Python          |
        |  (HTTP + board)  |  coffee.payment-captured|  takes the money |
        +--+--------^------+  | coffee.payment-declined+------------------+
           |        |
           |        | coffee.drink-started / drink-ready / drink-delivered   (also consumed by order-service,
           |        |                                                         which keeps the order timeline)
 coffee.drink-requested (one per cup)
           |        |
        +--v--------+------+  coffee.drink-ready    +------------------+
        | barista-service  |----------------------->|  pickup-service  |
        |  TypeScript      |                        |  .NET            |
        |  makes the drink |                        |  hands it over   |
        +------------------+                        +--------+---------+
                                          coffee.drink-delivered (back to order-service)
```

| Service | SDK | Consumes | Publishes |
| --- | --- | --- | --- |
| [order-service](../../dotnet/samples/Coffee.OrderService) | .NET | `payment-captured`, `payment-declined`, `drink-started`, `drink-ready`, `drink-delivered` | `order-placed`, `drink-requested` |
| [payment-service](payment-service/app.py) | Python | `order-placed` | `payment-captured`, `payment-declined` |
| [barista-service](barista-service/index.mjs) | TypeScript | `drink-requested` | `drink-started`, `drink-ready` |
| [pickup-service](../../dotnet/samples/Coffee.PickupService) | .NET | `drink-ready` | `drink-delivered` |
| [loyalty-service](../../go/examples/loyalty/main.go) | Go | `drink-delivered` | nothing (awards a point per delivered drink) |

The seven contracts are plain JSON Schema files in [`/contracts/coffee`](../../contracts/coffee); the registry seeds them
at startup. The .NET message types are in [`Coffee.Contracts`](../../dotnet/samples/Coffee.Contracts). The Python, TypeScript and Go
services use plain dictionaries / structs and are validated against the same schemas.

## Run it

```bash
docker compose --profile coffee up -d --build --wait     # from the repo root

curl -s -X POST localhost:5060/orders -H 'content-type: application/json' -d '{
  "customerName": "Ada", "paymentToken": "tok_visa",
  "items": [{"drink":"latte","size":"grande","milk":"oat","extraShots":1}] }'
# -> {"orderId":"9c2d...","total":6.25}

curl -s localhost:5060/orders/<orderId>      # status + per-drink state + timeline
python3 samples/coffee-shop/smoke.py          # the end-to-end check CI runs
docker compose --profile coffee down
```

A real order's timeline:

```
completed
+ 0.0s  order-placed      1 drink(s), total 6.25
+ 0.3s  payment-captured  6.25 captured by payment-service
+ 0.3s  drink-requested   grande latte
+ 0.3s  drink-started     Sam started a drink
+ 1.8s  drink-ready       drink is ready
+ 1.8s  drink-delivered   handed over by pickup-service
```

## Contracts first

Every service here **validates**, so every contract it uses must be registered before it starts. The Compose registry seeds the seven
contracts from [`/contracts/coffee`](../../contracts/coffee) at startup (a development convenience; real deployments register from CI, see
[Contract Lifecycle](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle)). A service that declares a contract the registry does not have fails
startup naming it. To prototype a new message before its contract exists, opt that one contract out of validation explicitly (for
example `m.publishes("coffee.new-thing:1.0", validate=False)` in Python); the other services keep validating everything they use.

## Things to try

* **Declined payment:** send `"paymentToken": "tok_declined"` (or a total over 100). The order ends `declined` and no drink is made.
* **Contract rejection:** send `"size": "gigantic"`. The order service answers `422` with `$.items[0].size` and nothing is
  published, because the payload is validated against `coffee.order-placed:1.0` before it leaves the process.
* **Fan-out:** each service owns its own queue per contract (`<service>.<contract>`). The Go loyalty-service consumes
  `coffee.drink-delivered` next to the order service (`docker compose logs -f loyalty-service`) without touching anything
  else; add your own service the same way.
* **Resilience:** `docker compose restart rabbitmq` while orders are flowing; services reconnect and carry on.
* **Failure path:** make a handler throw. After 5 attempts the message lands in `<service>.<contract>._error`
  (RabbitMQ UI at http://localhost:15672, guest/guest).

## Running a service outside Docker

With the base stack up (`docker compose up -d rabbitmq contract-registry`):

```bash
dotnet run --project dotnet/samples/Coffee.OrderService          # http://localhost:5000 by default; set ASPNETCORE_URLS
pip install -e python && python samples/coffee-shop/payment-service/app.py
(cd typescript && npm ci && npm run build) && (cd samples/coffee-shop/barista-service && npm install --install-links && node index.mjs)
(cd go && go run ./examples/loyalty)
```
