/**
 * Runs tasks sequentially per orderingKey while allowing different keys
 * to execute concurrently. Cleans up finished key chains to prevent memory leaks.
 */
export class OrderedQueueRunner {
  private readonly chains = new Map<string, Promise<void>>();

  run(key: string | undefined, task: () => Promise<void>): Promise<void> {
    if (!key) {
      return task();
    }

    const previous = this.chains.get(key) ?? Promise.resolve();
    const current = previous.catch(() => {}).then(task);

    const tail = current.finally(() => {
      if (this.chains.get(key) === tail) {
        this.chains.delete(key);
      }
    });

    this.chains.set(key, tail);
    return current;
  }
}
