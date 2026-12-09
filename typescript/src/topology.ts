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
