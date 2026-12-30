import { defineConfig } from "vitepress";

// Normalised once: a leading and a trailing slash, so the favicon link (which VitePress does not rebase) is right for any SITE_BASE.
const siteBase = `/${(process.env.SITE_BASE || "/PolyTransitProject/").replace(/^\/+|\/+$/g, "")}/`.replace(/^\/\/$/, "/");
const repo = "https://github.com/tomlazelle/PolyTransitProject";

export default defineConfig({
  title: "PolyTransit",
  description: "Contract-governed messaging for .NET, Python, TypeScript and Go, over one wire protocol.",
  base: siteBase,
  head: [["link", { rel: "icon", type: "image/png", href: `${siteBase}favicon.png` }]],
  cleanUrls: true,
  lastUpdated: true,
  srcExclude: ["README.md", "AUTHORING.md", "node_modules/**"],
  themeConfig: {
    nav: [
      { text: "Introduction", link: "/introduction/what-is-polytransit" },
      { text: "Getting started", link: "/getting-started/quickstart" },
      { text: "Guide", link: "/guide/contracts" },
      { text: "Transports", link: "/transports/overview" },
      { text: "Operations", link: "/operations/running" },
      { text: "Reference", link: "/reference/feature-matrix" },
    ],
    sidebar: {
      "/introduction/": [
        { text: "Introduction", items: [
          { text: "What is PolyTransit?", link: "/introduction/what-is-polytransit" },
          { text: "Features at a glance", link: "/introduction/features" },
          { text: "Core concepts", link: "/introduction/concepts" },
          { text: "How it compares", link: "/introduction/comparison" },
        ] },
      ],
      "/getting-started/": [
        { text: "Getting started", items: [
          { text: "Installation", link: "/getting-started/installation" },
          { text: "Local environment", link: "/getting-started/local-environment" },
          { text: "Quickstart", link: "/getting-started/quickstart" },
          { text: "The coffee shop sample", link: "/getting-started/coffee-shop" },
        ] },
      ],
      "/guide/": [
        { text: "Contracts", items: [
          { text: "Defining contracts", link: "/guide/contracts" },
          { text: "Validation", link: "/guide/validation" },
          { text: "Versioning and compatibility", link: "/guide/versioning" },
        ] },
        { text: "Messaging", items: [
          { text: "Publishing events", link: "/guide/publishing" },
          { text: "Consuming events", link: "/guide/consuming" },
          { text: "Commands", link: "/guide/commands" },
          { text: "Request and response", link: "/guide/request-response" },
          { text: "Retries and error queues", link: "/guide/error-handling" },
          { text: "Idempotent consumers", link: "/guide/idempotency" },
        ] },
        { text: "Reliability", items: [
          { text: "Transactional outbox", link: "/guide/outbox" },
          { text: "Scheduling", link: "/guide/scheduling" },
          { text: "Delivery guarantees", link: "/guide/delivery-guarantees" },
        ] },
        { text: "Building services", items: [
          { text: "Configuration", link: "/guide/configuration" },
          { text: "Health checks", link: "/guide/health" },
          { text: "Observability", link: "/guide/observability" },
          { text: "Testing", link: "/guide/testing" },
        ] },
      ],
      "/transports/": [
        { text: "Transports", items: [
          { text: "Overview", link: "/transports/overview" },
        ] },
        { text: "RabbitMQ", items: [
          { text: "Setup", link: "/transports/rabbitmq" },
          { text: "Queues and topology", link: "/transports/rabbitmq-topology" },
        ] },
        { text: "Azure Service Bus", items: [
          { text: "Setup", link: "/transports/azure-service-bus" },
          { text: "Entities and topology", link: "/transports/azure-service-bus-topology" },
        ] },
        { text: "AWS SNS/SQS", items: [
          { text: "Setup", link: "/transports/aws-sns-sqs" },
          { text: "Queues and topology", link: "/transports/aws-sns-sqs-topology" },
        ] },
      ],
      "/operations/": [
        { text: "Operations", items: [
          { text: "Running in production", link: "/operations/running" },
          { text: "Topology", link: "/operations/topology" },
          { text: "Cloud operations", link: "/operations/cloud-operations" },
          { text: "Inspecting and replaying failures", link: "/operations/replay" },
          { text: "Failed messages on Azure and AWS", link: "/operations/failed-messages-cloud" },
          { text: "Contract registry", link: "/operations/registry" },
        ] },
        { text: "Tooling", items: [
          { text: "Contract lifecycle", link: "/tooling/contract-lifecycle" },
          { text: "Contract CI", link: "/tooling/contract-ci" },
          { text: "Code generation", link: "/tooling/codegen" },
          { text: "Contract catalog", link: "/tooling/catalog" },
        ] },
      ],
      "/tooling/": [
        { text: "Tooling", items: [
          { text: "Contract lifecycle", link: "/tooling/contract-lifecycle" },
          { text: "Contract CI", link: "/tooling/contract-ci" },
          { text: "Code generation", link: "/tooling/codegen" },
          { text: "Contract catalog", link: "/tooling/catalog" },
        ] },
      ],
      "/reference/": [
        { text: "Reference", items: [
          { text: "Feature matrix", link: "/reference/feature-matrix" },
          { text: "Implementation documentation", link: "/reference/implementation" },
          { text: "Changelog", link: "/reference/changelog" },
        ] },
      ],
    },
    socialLinks: [{ icon: "github", link: repo }],
    editLink: { pattern: `${repo}/edit/main/website/:path`, text: "Edit this page on GitHub" },
    search: { provider: "local" },
    footer: { message: "Released under the Apache-2.0 license.", copyright: "PolyTransit contributors" },
  },
});
