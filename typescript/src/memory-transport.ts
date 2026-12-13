import type { ContractIdentity } from "./contracts.js";
import { EndpointNotFoundError, TransportUnavailableError, UnroutableMessageError } from "./errors.js";
import {
  TransportCapabilities, transportMessageId, type ConsumeSettings, type ConsumerEndpoint, type ConsumerTransport, type MessageTransport, type OutboundTransportMessage,
} from "./transport.js";

/**
 * An in-process transport: no broker, no dependencies. For unit tests and as a small reference for adapter authors.
 *
 * Events go to every consumer of the contract; commands to the endpoint's handler. It settles nothing (the disposition is only recorded),
 * so it is a test double, not a messaging system.
 */
export class InMemoryTransport implements MessageTransport, ConsumerTransport {
  readonly provider = "memory";
  readonly capabilities = TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.UnroutableDetection;
  readonly published: OutboundTransportMessage[] = [];
  readonly dispositions: string[] = [];
  private endpoints: ConsumerEndpoint[] = [];
  private started = false;

  constructor(readonly applicationName?: string) {}

  get isReady(): boolean {
    return this.started;
  }

  declarePublisher(_contract: ContractIdentity): void {}

  async start(): Promise<void> {
    this.started = true;
  }

  async stop(): Promise<void> {
    this.started = false;
  }

  consumerName(contract: ContractIdentity, command: boolean): string {
    return `${this.applicationName ?? "app"}.${contract.name}${command ? ".cmd" : ""}`;
  }

  async startConsuming(endpoints: ConsumerEndpoint[], _settings: ConsumeSettings): Promise<void> {
    this.endpoints = [...endpoints];
  }

  async stopConsuming(): Promise<void> {
    this.endpoints = [];
  }

  async publish(message: OutboundTransportMessage): Promise<void> {
    if (!this.started) throw new TransportUnavailableError("The in-memory transport is not started.");
    const command = message.endpoint !== undefined;
    if (command && this.applicationName !== undefined && message.endpoint !== this.applicationName) throw new EndpointNotFoundError(message.endpoint!, `No endpoint '${message.endpoint}' on the in-memory transport.`);
    const targets = this.endpoints.filter((e) => e.contract.equals(message.contract) && e.command === command);
    if (!targets.length) {
      if (command) throw new EndpointNotFoundError(message.endpoint!, `Endpoint '${message.endpoint}' has no handler for ${message.contract}.`);
      throw new UnroutableMessageError(`No consumer for ${message.contract}.`);
    }
    this.published.push(message);
    const inbound = { body: message.body, headers: { ...message.headers }, messageId: transportMessageId(message) };
    for (const t of targets) this.dispositions.push((await t.handler.handle(inbound)).disposition);
  }
}
