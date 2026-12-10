/** The single home of broker naming conventions (protocol section 4). */
export const exchangeName = (contractName: string) => `message.${contractName}`;
export const queueName = (application: string, contractName: string) => `${application}.${contractName}`;
export const invalidQueueName = (queue: string) => `${queue}._invalid`;
export const errorQueueName = (queue: string) => `${queue}._error`;
/** A logical endpoint name (conformance/commands/addressing.json): 1-128 ASCII letters, digits, '.', '_' or '-', not starting with a symbol. */
export const validEndpoint = (endpoint: unknown): endpoint is string => typeof endpoint === "string" && /^(?!amq\.)[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/i.test(endpoint);
/** Where commands for `endpoint` wait; bound to no exchange, reached through the default exchange (docs/adr/002-command-routing.md). */
export const commandQueueName = (endpoint: string, contractName: string) => `${endpoint}.${contractName}._command`;
export const retryQueueName = (queue: string, delayMs: number) => `${queue}._retry.${delayMs}`;

/** The private reply queue of one caller process (docs/adr/003-request-response.md); `instanceId` is 32 lower-case hex characters. */
export const replyQueueName = (application: string, instanceId: string) => `${application}._reply.${instanceId}`;
/** Whether a responder may publish a reply to `address` (conformance/requests/reply-address.json): only ever a reply queue, never any other queue. */
export const validReplyAddress = (address: unknown): address is string => {
  if (typeof address !== "string") return false;
  const m = /^(.+)\._reply\.[0-9a-f]{32}$/s.exec(address);
  return m !== null && validEndpoint(m[1]) && !address.toLowerCase().startsWith("amq.");
};
/** A response error code (docs/adr/003-request-response.md). */
export const validFailureCode = (code: unknown): code is string => typeof code === "string" && /^[a-z][a-z0-9-]{0,63}$/.test(code);
