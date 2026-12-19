// Share only a preferred discovery seed inside one workspace. Owners and
// credentials are specific to each fresh admission and are never cached here.
export class DiscoverySeeds {
  #preferred;
  select(origins) {
    return origins.has(this.#preferred) ? this.#preferred : origins.values().next().value;
  }
  unavailable(origin, origins) {
    if (origin !== this.select(origins)) return; // stale concurrent failure
    const list = [...origins];
    this.#preferred = list[(list.indexOf(origin) + 1) % list.length];
  }
}

// Explicit opt-in for long-running subscriptions. The underlying reader owns
// the attempt budget. Only exhaustion enters a cooldown, never a finite read,
// an application failure, or a credential refusal.
export function continuousReader(open, { onExhausted, allowRefresh } = {}) {
  let current = open(), closed = false, cancel;
  return {
    async run() {
      while (!closed) {
        try { return await current.run(); }
        catch (error) {
          if (closed) return;
          if (error?.code === 'retry_exhausted') {
            onExhausted?.();
            if (closed) return;
            await new Promise(resolve => {
              const timer = setTimeout(resolve, 15000 + Math.floor(Math.random() * 15000));
              cancel = () => { clearTimeout(timer); resolve(); };
            });
            cancel = undefined;
          } else if (error?.code !== 'refresh_required' || !allowRefresh?.()) throw error;
          if (!closed) current = open();
        }
      }
    },
    close() {
      if (closed) return;
      closed = true;
      cancel?.();
      current.close();
    },
  };
}
