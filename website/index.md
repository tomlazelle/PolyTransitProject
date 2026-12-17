---
layout: home
hero:
  name: PolyTransit
  text: Messaging where the contract is the product
  image:
    src: /logo.png
    alt: PolyTransitProject, contract first messaging
  tagline: One wire protocol and one set of JSON Schema contracts, shared by .NET, Python, TypeScript and Go services. RabbitMQ, Azure Service Bus and AWS SNS/SQS.
  actions:
    - theme: brand
      text: Get started
      link: /getting-started/quickstart
    - theme: alt
      text: Features at a glance
      link: /introduction/features
    - theme: alt
      text: What is PolyTransit?
      link: /introduction/what-is-polytransit
    - theme: alt
      text: GitHub
      link: https://github.com/tomlazelle/PolyTransitProject
features:
  - title: Contracts first
    details: JSON Schema is the source of truth. A C# record, a Python dict and a Go struct all satisfy the same contract, and an invalid message never reaches the broker or your handler.
  - title: Four languages, one protocol
    details: A .NET service publishes, a Go service consumes, a Python service replies. Nothing .NET-specific is on the wire, and a shared conformance suite keeps the SDKs honest.
  - title: Built for failure
    details: Retries with delay, error and invalid queues, an idempotency inbox, a transactional outbox and scheduled delivery, with honest at-least-once semantics.
  - title: Pick your broker
    details: RabbitMQ everywhere; Azure Service Bus and AWS SNS/SQS as optional, isolated adapters. Nothing you do not use is pulled in.
---
