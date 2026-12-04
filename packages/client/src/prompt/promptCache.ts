import { getGlobalLogger } from "@langfuse/core";

import type { LangfusePromptClient } from "./promptClients.js";

export const DEFAULT_PROMPT_CACHE_TTL_SECONDS = 60;

/**
 * Structured identity of a prompt lookup. The canonical cache key is
 * derived from these parts; keeping the parts alongside each entry lets
 * invalidation match a prompt name exactly together with all of its
 * version/label keys instead of relying on string prefixes.
 *
 * @public
 */
export interface PromptCacheKeyParts {
  /** Exact prompt name (folder paths are included, e.g. `folder/greet`). */
  name: string;
  /** Specific prompt version, when the lookup is pinned to a version. */
  version?: number;
  /** Deployment label, when the lookup is pinned to a label. */
  label?: string;
}

type PromptSelectorKind = "default" | "version" | "label";

interface PromptSelector {
  kind: PromptSelectorKind;
  version?: number;
  label?: string;
}

function resolveSelector(parts: PromptCacheKeyParts): PromptSelector {
  if (parts.version !== undefined) {
    return { kind: "version", version: parts.version };
  }

  // `production` is the implicit default selector for a name-only lookup,
  // so an explicit production label normalizes to the same key.
  if (
    parts.label !== undefined &&
    parts.label !== "" &&
    parts.label !== "production"
  ) {
    return { kind: "label", label: parts.label };
  }

  return { kind: "default" };
}

/**
 * Builds the canonical cache key for a prompt lookup.
 *
 * The default (latest production) lookup is keyed by the exact name.
 * Versioned and non-production label keys keep the historical
 * `"<name>-version:<n>"` and `"<name>-label:<label>"` shapes so entries
 * written by older SDK versions remain recognizable.
 *
 * @public
 */
export function createPromptCacheKey(parts: PromptCacheKeyParts): string {
  const selector = resolveSelector(parts);

  switch (selector.kind) {
    case "version":
      return `${parts.name}-version:${selector.version}`;
    case "label":
      return `${parts.name}-label:${selector.label}`;
    case "default":
      return parts.name;
  }
}

/**
 * Returns whether a flat cache key belongs to the exact prompt-name family.
 *
 * Matches the name itself plus the canonical version/label suffix keys.
 * The suffix separator is anchored to the exact name, so invalidating
 * `greet` never touches `greeting` or `greet-old`.
 *
 * @public
 */
export function promptCacheKeyBelongsToName(
  key: string,
  name: string,
): boolean {
  if (key === name) {
    return true;
  }

  return key.startsWith(`${name}-version:`) || key.startsWith(`${name}-label:`);
}

/**
 * A single cached prompt entry with its expiry.
 *
 * @public
 */
export class LangfusePromptCacheItem {
  private readonly _expiry: number;

  constructor(
    public value: LangfusePromptClient,
    ttlSeconds: number,
    now: number = Date.now(),
  ) {
    this._expiry = now + ttlSeconds * 1000;
  }

  get expiry(): number {
    return this._expiry;
  }

  get isExpired(): boolean {
    return Date.now() > this._expiry;
  }
}

interface SharedPromptEntry {
  readonly key: string;
  readonly parts: PromptCacheKeyParts;
  item: LangfusePromptCacheItem;
  generation: number;
}

interface SharedInflightRequest {
  readonly promise: Promise<LangfusePromptClient>;
  readonly generation: number;
}

/**
 * Process-wide shared backing store for all prompt caches.
 *
 * Every {@link LangfusePromptCache} (one per `PromptManager`, i.e. one per
 * page/client) keeps a small local index, while entries, generations and
 * in-flight requests live here. All managers in the same process therefore
 * share one copy of each prompt and one request per canonical key.
 *
 * Each key carries a monotonically increasing generation. Invalidating a
 * name family bumps the generations of its keys and detaches any in-flight
 * request; when a response that was started before the invalidation settles,
 * its captured generation no longer matches and the write is skipped, so a
 * late stale response can never overwrite a newer value.
 */
class SharedPromptCacheStore {
  private readonly entries = new Map<string, SharedPromptEntry>();
  private readonly generations = new Map<string, number>();
  private readonly inflight = new Map<string, SharedInflightRequest>();
  private readonly indexes = new Set<LangfusePromptCache>();

  registerIndex(index: LangfusePromptCache): void {
    this.indexes.add(index);
  }

  unregisterIndex(index: LangfusePromptCache): void {
    this.indexes.delete(index);
  }

  /** Drops every entry, generation, in-flight slot and local index. */
  clear(): void {
    this.entries.clear();
    this.generations.clear();
    this.inflight.clear();
    for (const index of this.indexes) {
      index.clearLocalIndex();
    }
  }

  currentGeneration(key: string): number {
    return this.generations.get(key) ?? 0;
  }

  lookup(key: string): LangfusePromptCacheItem | null {
    return this.entries.get(key)?.item ?? null;
  }

  isInFlight(key: string): boolean {
    return this.inflight.has(key);
  }

  /**
   * Writes an entry directly (used by the legacy `set` API and seeding).
   * The entry inherits the current generation for its key.
   */
  put(
    key: string,
    item: LangfusePromptCacheItem,
    parts?: PromptCacheKeyParts,
  ): void {
    this.entries.set(key, {
      key,
      parts: parts ?? { name: key },
      item,
      generation: this.currentGeneration(key),
    });
  }

  /**
   * Commits a fetched entry only when the generation captured at dispatch
   * is still current. Returns whether the write happened.
   */
  commit(
    key: string,
    item: LangfusePromptCacheItem,
    capturedGeneration: number,
    parts: PromptCacheKeyParts,
  ): boolean {
    const currentGeneration = this.currentGeneration(key);
    if (capturedGeneration !== currentGeneration) {
      getGlobalLogger().debug(
        `Ignoring stale prompt cache response for '${key}': request generation ${capturedGeneration} is behind current generation ${currentGeneration}.`,
      );
      return false;
    }

    this.entries.set(key, { key, parts, item, generation: capturedGeneration });
    return true;
  }

  /**
   * Coalesces concurrent loads for the same key into a single request.
   * The leader's loader runs immediately; concurrent callers receive the
   * same promise. Invalidation removes the coalescing slot and bumps the
   * generation, so a fetch started afterwards issues a fresh request while
   * the older request keeps running and is guarded by generation on commit.
   */
  async coalesce(
    key: string,
    load: () => Promise<LangfusePromptClient>,
  ): Promise<LangfusePromptClient> {
    const existing = this.inflight.get(key);
    if (existing) {
      return existing.promise;
    }

    const generation = this.currentGeneration(key);
    const promise = load();

    this.inflight.set(key, { promise, generation });
    const clearSlot = () => {
      const current = this.inflight.get(key);
      if (current && current.promise === promise) {
        this.inflight.delete(key);
      }
    };
    // Handle both outcomes so the cleanup chain never produces an
    // unhandled rejection of its own.
    promise.then(clearSlot, clearSlot);

    return promise;
  }

  /**
   * Evicts every key belonging to `name` from the shared store, bumps their
   * generations, detaches superseded in-flight requests and clears the same
   * family from every registered local index.
   */
  invalidateName(name: string): string[] {
    const removedKeys = new Set<string>();

    for (const key of [...this.entries.keys()]) {
      const entry = this.entries.get(key);
      const matches =
        (entry?.parts !== undefined && entry.parts.name === name) ||
        promptCacheKeyBelongsToName(key, name);

      if (matches) {
        this.entries.delete(key);
        removedKeys.add(key);
        this.supersede(key);
      }
    }

    for (const key of [...this.inflight.keys()]) {
      if (promptCacheKeyBelongsToName(key, name)) {
        removedKeys.add(key);
        this.supersede(key);
      }
    }

    for (const index of this.indexes) {
      index.handleSharedInvalidation(name);
    }

    getGlobalLogger().debug(
      "Invalidated prompt cache family for",
      name,
      "keys:",
      [...removedKeys],
    );

    return [...removedKeys];
  }

  private supersede(key: string): void {
    this.generations.set(key, this.currentGeneration(key) + 1);
    this.inflight.delete(key);
  }
}

const sharedPromptCacheStore = new SharedPromptCacheStore();

/**
 * Returns the process-wide shared prompt cache store.
 *
 * @internal
 */
export function getSharedPromptCacheStore(): SharedPromptCacheStore {
  return sharedPromptCacheStore;
}

/**
 * Resets the shared prompt cache store and all attached local indexes.
 * Primarily intended for test isolation.
 *
 * @internal
 */
export function resetSharedPromptCacheStore(): void {
  sharedPromptCacheStore.clear();
}

/**
 * Two-tier prompt cache used by {@link PromptManager}.
 *
 * Each manager owns a local index (a fast per-manager map). Entries and
 * request coalescing are backed by a process-wide shared store so that
 * multiple managers/pages share one copy of the cache and one in-flight
 * request per key.
 *
 * @public
 */
export class LangfusePromptCache {
  private readonly _cache = new Map<string, LangfusePromptCacheItem>();
  private readonly _defaultTtlSeconds: number;
  private readonly _refreshingKeys = new Map<string, Promise<void>>();
  private readonly _shared: SharedPromptCacheStore;

  constructor(sharedStore?: SharedPromptCacheStore) {
    this._defaultTtlSeconds = DEFAULT_PROMPT_CACHE_TTL_SECONDS;
    this._shared = sharedStore ?? getSharedPromptCacheStore();
    this._shared.registerIndex(this);
  }

  public getIncludingExpired(key: string): LangfusePromptCacheItem | null {
    const localItem = this._cache.get(key);
    if (localItem) {
      return localItem;
    }

    // Local index miss: fall back to the shared store and mirror the hit
    // into the local index for subsequent reads.
    const sharedItem = this._shared.lookup(key);
    if (sharedItem) {
      this._cache.set(key, sharedItem);
      return sharedItem;
    }

    return null;
  }

  public createKey(params: PromptCacheKeyParts): string {
    return createPromptCacheKey(params);
  }

  public set(
    key: string,
    value: LangfusePromptClient,
    ttlSeconds?: number,
  ): void {
    const effectiveTtlSeconds = ttlSeconds ?? this._defaultTtlSeconds;
    const item = new LangfusePromptCacheItem(value, effectiveTtlSeconds);
    this._cache.set(key, item);
    this._shared.put(key, item);
  }

  public addRefreshingPromise(key: string, promise: Promise<any>): void {
    this._refreshingKeys.set(key, promise);
    promise
      .then(() => {
        this._refreshingKeys.delete(key);
      })
      .catch(() => {
        this._refreshingKeys.delete(key);
      });
  }

  public isRefreshing(key: string): boolean {
    return this._refreshingKeys.has(key) || this._shared.isInFlight(key);
  }

  /**
   * Coalesces a prompt fetch for `key` across all managers sharing this
   * store and commits the result with generation protection.
   *
   * The `load` callback performs the API request and builds the prompt
   * client. Its result is written only if the generation captured at
   * dispatch is still current when the response settles.
   *
   * @internal
   */
  public async fetchAndStore(
    key: string,
    parts: PromptCacheKeyParts,
    ttlSeconds: number | undefined,
    load: () => Promise<LangfusePromptClient>,
  ): Promise<LangfusePromptClient> {
    return this._shared.coalesce(key, async () => {
      const capturedGeneration = this._shared.currentGeneration(key);
      const prompt = await load();

      const item = new LangfusePromptCacheItem(
        prompt,
        ttlSeconds ?? this._defaultTtlSeconds,
      );
      const committed = this._shared.commit(
        key,
        item,
        capturedGeneration,
        parts,
      );

      if (committed) {
        this._cache.set(key, item);
      }

      return prompt;
    });
  }

  /**
   * Invalidates the exact prompt-name family: the name key itself and all
   * of its version/label keys. Similarly named prompts such as `greeting`
   * or `greet-old` are never touched when invalidating `greet`.
   */
  public invalidate(promptName: string): void {
    this._shared.invalidateName(promptName);
  }

  /** @internal Removes family keys from this manager's local index. */
  public handleSharedInvalidation(promptName: string): void {
    for (const key of this._cache.keys()) {
      if (promptCacheKeyBelongsToName(key, promptName)) {
        this._cache.delete(key);
      }
    }
  }

  /** @internal Clears the local index (used by shared-store reset). */
  public clearLocalIndex(): void {
    this._cache.clear();
  }
}
