import type { LoggerAdapter } from '../types/adapter.types.js';

export const defaultLogger: LoggerAdapter = {
  log: (msg, ctx) => console.log(`[${ctx ?? 'RabbitMQ'}] ${msg}`),
  warn: (msg, ctx) => console.warn(`[${ctx ?? 'RabbitMQ'}] ${msg}`),
  error: (msg, trace, ctx) =>
    console.error(`[${ctx ?? 'RabbitMQ'}] ${msg}`, trace ?? ''),
};
