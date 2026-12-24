import * as amqplib from 'amqplib';
import { EventEmitter } from 'node:events';
import type { LoggerAdapter } from '../types/adapter.types.js';
import type { ResolvedRabbitMqConfig } from '../types/config.types.js';

const defaultLogger: LoggerAdapter = {
  log: (msg, ctx) => console.log(`[${ctx ?? 'RabbitMQ'}] ${msg}`),
  warn: (msg, ctx) => console.warn(`[${ctx ?? 'RabbitMQ'}] ${msg}`),
  error: (msg, trace, ctx) =>
    console.error(`[${ctx ?? 'RabbitMQ'}] ${msg}`, trace ?? ''),
};

/**
 * Manages a shared AMQP TCP connection with per-instance channels,
 * reference-counted graceful shutdown, and configurable auto-reconnect.
 */
export class ConnectionManager {
  private static sharedConnection: amqplib.ChannelModel | null = null;
  private static connectingPromise: Promise<amqplib.ChannelModel> | null = null;
  private static activeInstances = 0;

  public readonly events = new EventEmitter();

  private channel: amqplib.ConfirmChannel | null = null;
  private connection: amqplib.ChannelModel | null = null;
  private hasJoinedPool = false;
  private reconnectTries = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private isShuttingDown = false;
  private readonly logger: LoggerAdapter;

  private readonly onConnectionClose = () =>
    void this.handleDisconnect('Disconnected from RabbitMQ');
  private readonly onConnectionError = (err: Error) =>
    void this.handleDisconnect(`RabbitMQ connection error: ${err.message}`, err);

  constructor(
    private readonly config: ResolvedRabbitMqConfig,
    logger?: LoggerAdapter,
  ) {
    this.logger = logger ?? defaultLogger;
  }

  getConfig(): ResolvedRabbitMqConfig {
    return this.config;
  }

  getChannel(): amqplib.ConfirmChannel | null {
    return this.channel;
  }

  async connect(): Promise<void> {
    if (
      this.channel &&
      this.connection === ConnectionManager.sharedConnection
    ) {
      return;
    }

    try {
      this.clearReconnectTimer();
      this.connection = await this.getOrCreateSharedConnection();

      if (!this.hasJoinedPool) {
        this.hasJoinedPool = true;
        ConnectionManager.activeInstances++;
      }

      this.connection.removeListener('close', this.onConnectionClose);
      this.connection.removeListener('error', this.onConnectionError);
      this.connection.on('close', this.onConnectionClose);
      this.connection.on('error', this.onConnectionError);

      this.channel = await this.connection.createConfirmChannel();
      this.channel.on('close', () => {
        if (!this.isShuttingDown) {
          this.logger.warn('RabbitMQ channel closed.', ConnectionManager.name);
        }
        this.channel = null;
      });
      this.channel.on('error', (err: Error) => {
        this.logger.error(
          `RabbitMQ channel error: ${err.message}`,
          err.stack,
          ConnectionManager.name,
        );
        this.channel = null;
      });
      this.reconnectTries = 0;
      this.events.emit('connected');
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger.error(
        `Failed to connect to RabbitMQ: ${msg}`,
        undefined,
        ConnectionManager.name,
      );
      if (!this.isShuttingDown) {
        await this.scheduleReconnect();
      }
    }
  }

  async closeChannel(): Promise<void> {
    if (this.channel) {
      await this.channel.close().catch(() => {});
      this.channel = null;
    }
  }

  async close(): Promise<void> {
    this.isShuttingDown = true;
    this.clearReconnectTimer();
    await this.closeChannel();

    if (this.hasJoinedPool) {
      this.hasJoinedPool = false;
      ConnectionManager.activeInstances = Math.max(
        0,
        ConnectionManager.activeInstances - 1,
      );
    }

    if (this.connection) {
      this.connection.removeListener('close', this.onConnectionClose);
      this.connection.removeListener('error', this.onConnectionError);
      this.connection = null;
    }
    if (
      ConnectionManager.activeInstances === 0 &&
      ConnectionManager.sharedConnection
    ) {
      const conn = ConnectionManager.sharedConnection;
      ConnectionManager.sharedConnection = null;
      await conn.close().catch(() => {});
    }
  }

  private async getOrCreateSharedConnection(): Promise<amqplib.ChannelModel> {
    if (ConnectionManager.sharedConnection) {
      return ConnectionManager.sharedConnection;
    }

    if (!ConnectionManager.connectingPromise) {
      const params: amqplib.Options.Connect = {
        heartbeat: this.config.heartbeatInterval,
        ...(this.config.username ? { username: this.config.username } : {}),
        ...(this.config.password ? { password: this.config.password } : {}),
      };

      ConnectionManager.connectingPromise = amqplib
        .connect(this.config.connectionUrl, params)
        .then((conn) => {
          ConnectionManager.sharedConnection = conn;
          for (const event of ['close', 'error'] as const) {
            conn.on(event, () => {
              if (ConnectionManager.sharedConnection === conn) {
                ConnectionManager.sharedConnection = null;
              }
            });
          }
          this.logger.log(
            'RabbitMQ shared connection established.',
            ConnectionManager.name,
          );
          return conn;
        })
        .finally(() => {
          ConnectionManager.connectingPromise = null;
        });
    }

    return ConnectionManager.connectingPromise;
  }

  private async handleDisconnect(reason: string, error?: Error): Promise<void> {
    if (this.isShuttingDown) return;
    if (error) {
      this.logger.error(reason, error.stack, ConnectionManager.name);
    } else {
      this.logger.warn(reason, ConnectionManager.name);
    }
    this.clearReconnectTimer();
    await this.scheduleReconnect();
  }

  private async scheduleReconnect(): Promise<void> {
    return new Promise<void>((resolve) => {
      this.reconnectTimer = setTimeout(async () => {
        this.reconnectTries++;
        if (
          this.config.reconnectPolicy &&
          this.reconnectTries > this.config.maxReconnectTries
        ) {
          this.logger.error(
            'Maximum reconnect tries reached, exiting.',
            undefined,
            ConnectionManager.name,
          );
          process.exit(1);
        }
        await this.connect();
        resolve();
      }, this.config.reconnectDelayMs);
    });
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}
