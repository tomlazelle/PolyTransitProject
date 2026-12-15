# The coffee shop sample

After this page you can run a five-service, four-language system on your machine and know which file to read in each service to see how it uses PolyTransit.

A customer orders a drink and the order flows through services written in .NET, Python, TypeScript and Go. They talk only through
contract-validated messages, over seven contracts in `contracts/coffee`.

```text
            POST /orders
                 |
        +--------v---------+  coffee.order-placed    +------------------+
        |  order-service   |------------------------>| payment-service  |
        |  .NET            |<------------------------|  Python          |
        +--+--------^------+  coffee.payment-captured+------------------+
           |        |         coffee.payment-declined
 coffee.drink-requested (one per cup)
           |        |  drink-started / drink-ready / drink-delivered
        +--v--------+------+  coffee.drink-ready    +------------------+
        | barista-service  |----------------------->|  pickup-service  |
        |  TypeScript      |                        |  .NET            |
        +------------------+                        +--------+---------+
                                          coffee.drink-delivered (to order-service and loyalty-service, Go)
```

## Run it

From the repository root, with Docker:

```bash
docker compose --profile coffee up -d --build --wait

curl -s -X POST localhost:5060/orders -H 'content-type: application/json' -d '{
  "customerName": "Ada", "paymentToken": "tok_visa",
  "items": [{"drink":"latte","size":"grande","milk":"oat","extraShots":1}] }'

curl -s localhost:5060/orders/<orderId>        # status, per-drink state and the event timeline
python3 samples/coffee-shop/smoke.py            # the end-to-end check CI runs
docker compose --profile coffee down
```

## What to read in each service

| Service | SDK | Read this | It shows |
| --- | --- | --- | --- |
| order-service | .NET | [`dotnet/samples/Coffee.OrderService`](https://github.com/tomlazelle/PolyTransitProject/tree/main/dotnet/samples/Coffee.OrderService) | publishing, consuming five contracts, HTTP entry point, contract rejection returning 422 |
| payment-service | Python | [`samples/coffee-shop/payment-service/app.py`](https://github.com/tomlazelle/PolyTransitProject/blob/main/samples/coffee-shop/payment-service/app.py) | consume one event, publish one of two outcomes, plain dicts |
| barista-service | TypeScript | [`samples/coffee-shop/barista-service/index.mjs`](https://github.com/tomlazelle/PolyTransitProject/blob/main/samples/coffee-shop/barista-service/index.mjs) | consume and publish with plain objects |
| pickup-service | .NET | [`dotnet/samples/Coffee.PickupService`](https://github.com/tomlazelle/PolyTransitProject/tree/main/dotnet/samples/Coffee.PickupService) | a small consumer that publishes a follow-up event |
| loyalty-service | Go | [`go/examples/loyalty/main.go`](https://github.com/tomlazelle/PolyTransitProject/blob/main/go/examples/loyalty/main.go) | a consumer that publishes nothing: fan-out without touching other services |

The .NET message types are in [`Coffee.Contracts`](https://github.com/tomlazelle/PolyTransitProject/tree/main/dotnet/samples/Coffee.Contracts); the Python, TypeScript and Go services use dicts, objects and structs validated against the same schemas in [`contracts/coffee`](https://github.com/tomlazelle/PolyTransitProject/tree/main/contracts/coffee).

## Things to try

- **Declined payment:** send `"paymentToken": "tok_declined"` (or a total over 100). The order ends `declined` and no drink is made.
- **Contract rejection:** send `"size": "gigantic"`. The order service answers `422` naming `$.items[0].size`, and nothing is published.
- **Fan-out:** each service owns its own queue per contract. Watch the Go loyalty service with `docker compose logs -f loyalty-service`, then add a service of your own the same way.
- **Resilience:** `docker compose restart rabbitmq` while orders flow; services reconnect and carry on.
- **Failure path:** make a handler throw. After 5 attempts the message lands in `<service>.<contract>._error` (RabbitMQ UI at `http://localhost:15672`).

## Running a service outside Docker

With `docker compose up -d rabbitmq contract-registry` running:

```bash
dotnet run --project dotnet/samples/Coffee.OrderService
pip install -e python && python samples/coffee-shop/payment-service/app.py
(cd typescript && npm ci && npm run build) && (cd samples/coffee-shop/barista-service && npm install --install-links && node index.mjs)
(cd go && go run ./examples/loyalty)
```

## Next

- [Quickstart](/getting-started/quickstart)
- [Publishing events](/guide/publishing)
- [Retries and error queues](/guide/error-handling)

## Going deeper

- [Coffee shop README](https://github.com/tomlazelle/PolyTransitProject/blob/main/samples/coffee-shop/README.md)
