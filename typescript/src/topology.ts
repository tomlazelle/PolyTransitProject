/** The single home of broker naming conventions (protocol section 4). */
export const exchangeName = (contractName: string) => `message.${contractName}`;
export const queueName = (application: string, contractName: string) => `${application}.${contractName}`;
export const invalidQueueName = (queue: string) => `${queue}._invalid`;
export const errorQueueName = (queue: string) => `${queue}._error`;
export const retryQueueName = (queue: string, delayMs: number) => `${queue}._retry.${delayMs}`;
