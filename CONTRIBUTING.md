# Contributing to PolyTransit

Thanks for helping. PolyTransit is a language-neutral messaging protocol with per-language SDKs, so the most valuable
changes are often to the protocol and its tests rather than to one SDK.

## Ground rules

* **The protocol is the product.** [`docs/protocol.md`](docs/protocol.md) and [`conformance/`](conformance/README.md)
  define behaviour. A change to what goes on the wire needs both updated, and every SDK must still pass the suite.
* **Contracts are immutable.** Never edit a published `contracts/**/<version>.json`; add a new version.
* **Tests with every change.** Bug fixes get a failing test first. Integration tests use a real RabbitMQ via Testcontainers.
* **No secrets, personal paths or personal email addresses** in any file, test or fixture.

## Development

Requires the .NET 10 SDK and Docker.

```bash
cd dotnet
dotnet build
dotnet test tests/PolyTransit.Client.Tests   # fast, no Docker
dotnet test                                  # everything, needs Docker
```

`docker compose up --build` from the repo root starts the full sample stack.

## Pull requests

1. Open an issue first for anything larger than a small fix, especially protocol changes.
2. Keep a PR to one concern; describe what and why.
3. CI must pass (build, tests, pack, Compose smoke test).

## Adding a language SDK

Implement protocol v1 as written, pass every case in `conformance/`, and add a cross-language test against the .NET
sample, and extend `interop/run.py` so the new SDK joins the matrix. Ambiguities you hit are protocol bugs: fix `docs/protocol.md` and add a conformance case.

## License

By contributing you agree your contributions are licensed under the [Apache License 2.0](LICENSE).
