import {
  getGlobalLogger,
  type LangfuseAPIClient,
  type Prompt,
} from "@langfuse/core";
import {
  LangfusePromptCache,
  PromptManager,
  TextPromptClient,
  resetSharedPromptCacheStore,
} from "@langfuse/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

type Deferred<T> = {
  promise: Promise<T>;
  resolve: (value: T) => void;
};

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

function textPromptData(
  name: string,
  content: string,
  version = 1,
  labels: string[] = ["production"],
): Prompt.Text {
  return {
    type: "text",
    name,
    version,
    prompt: content,
    labels,
    tags: [],
    config: {},
  };
}

function createApiClientMock(
  getMock: ReturnType<typeof vi.fn>,
  overrides: {
    deleteMock?: ReturnType<typeof vi.fn>;
    updateMock?: ReturnType<typeof vi.fn>;
  } = {},
): LangfuseAPIClient {
  return {
    prompts: {
      get: getMock,
      delete: overrides.deleteMock ?? vi.fn().mockResolvedValue(undefined),
      create: vi.fn(),
    },
    promptVersion: {
      update: overrides.updateMock ?? vi.fn().mockResolvedValue(undefined),
    },
  } as unknown as LangfuseAPIClient;
}

function createManager(
  apiClient: LangfuseAPIClient,
  timeoutSeconds?: number,
): PromptManager {
  return new PromptManager({ apiClient, timeoutSeconds });
}

function cacheOf(manager: PromptManager): LangfusePromptCache {
  return (manager as unknown as { cache: LangfusePromptCache }).cache;
}

describe("PromptManager shared prompt cache", () => {
  beforeEach(() => {
    resetSharedPromptCacheStore();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("normalizes keys so omitted and explicit production labels share one key", () => {
    const cache = new LangfusePromptCache();

    expect(cache.createKey({ name: "greet" })).toBe("greet");
    expect(cache.createKey({ name: "greet", label: "production" })).toBe(
      "greet",
    );
    expect(cache.createKey({ name: "greet", version: 2 })).toBe(
      "greet-version:2",
    );
    expect(cache.createKey({ name: "greet", label: "staging" })).toBe(
      "greet-label:staging",
    );
  });

  it("matches only the exact name family when invalidating", async () => {
    const getMock = vi.fn(async (name: string) =>
      textPromptData(name, `content-${name}`),
    );
    const manager = createManager(createApiClientMock(getMock));

    await manager.get("greet");
    await manager.get("greet", { label: "production" });
    await manager.get("greet", { version: 2 });
    await manager.get("greet", { label: "staging" });
    await manager.get("greeting");
    await manager.get("greet-old");

    expect(getMock).toHaveBeenCalledTimes(5);

    cacheOf(manager).invalidate("greet");

    const refetched = await manager.get("greet");
    expect(refetched.prompt).toBe("content-greet");
    expect(getMock).toHaveBeenCalledTimes(6);

    await manager.get("greeting");
    await manager.get("greet-old");
    expect(getMock).toHaveBeenCalledTimes(6);

    await manager.get("greet", { version: 2 });
    await manager.get("greet", { label: "staging" });
    expect(getMock).toHaveBeenCalledTimes(8);
  });

  it("invalidates through delete without touching similarly named prompts", async () => {
    const getMock = vi.fn(async (name: string) =>
      textPromptData(name, `content-${name}`),
    );
    const deleteMock = vi.fn().mockResolvedValue(undefined);
    const manager = createManager(createApiClientMock(getMock, { deleteMock }));

    await manager.get("greet");
    await manager.get("greeting");
    await manager.get("greet-old");

    await manager.delete("greet");

    expect(deleteMock).toHaveBeenCalledTimes(1);
    expect(deleteMock.mock.calls[0]?.[0]).toBe("greet");

    await manager.get("greet");
    await manager.get("greeting");
    await manager.get("greet-old");

    expect(getMock).toHaveBeenCalledTimes(4);
  });

  it("shares one copy and one request between two managers (two pages)", async () => {
    const getMock = vi.fn(async (name: string) =>
      textPromptData(name, `shared-${name}`),
    );
    const apiClient = createApiClientMock(getMock);
    const pageOne = createManager(apiClient);
    const pageTwo = createManager(apiClient);

    const first = await pageOne.get("shared-greet");
    const second = await pageTwo.get("shared-greet");

    expect(getMock).toHaveBeenCalledTimes(1);
    expect(first.prompt).toBe("shared-shared-greet");
    expect(second.prompt).toBe("shared-shared-greet");
    expect(second).toBe(first);
  });

  it("coalesces concurrent requests across two managers in the same frame", async () => {
    const gate = deferred<Prompt.Text>();
    const getMock = vi.fn(() => gate.promise);
    const apiClient = createApiClientMock(getMock);
    const pageOne = createManager(apiClient);
    const pageTwo = createManager(apiClient);

    const firstPromise = pageOne.get("frame-greet");
    const secondPromise = pageTwo.get("frame-greet");

    await vi.waitFor(() => expect(getMock).toHaveBeenCalledTimes(1));

    gate.resolve(textPromptData("frame-greet", "frame-value"));
    const [first, second] = await Promise.all([firstPromise, secondPromise]);

    expect(getMock).toHaveBeenCalledTimes(1);
    expect(first.prompt).toBe("frame-value");
    expect(second.prompt).toBe("frame-value");
  });

  it("coalesces same-frame callers even when cache TTL is disabled", async () => {
    const gate = deferred<Prompt.Text>();
    const getMock = vi.fn(() => gate.promise);
    const manager = createManager(createApiClientMock(getMock));

    const firstPromise = manager.get("ttl-off-greet", {
      cacheTtlSeconds: 0,
    });
    const secondPromise = manager.get("ttl-off-greet", {
      cacheTtlSeconds: 0,
    });

    await vi.waitFor(() => expect(getMock).toHaveBeenCalledTimes(1));

    gate.resolve(textPromptData("ttl-off-greet", "deduped-value"));
    const [first, second] = await Promise.all([firstPromise, secondPromise]);

    expect(getMock).toHaveBeenCalledTimes(1);
    expect(first.prompt).toBe("deduped-value");
    expect(second.prompt).toBe("deduped-value");

    // With caching disabled, a later call fetches again once the flight settles.
    getMock.mockImplementation(async (name: string) =>
      textPromptData(name, "fresh-after-settle"),
    );
    const later = await manager.get("ttl-off-greet", {
      cacheTtlSeconds: 0,
    });
    expect(later.prompt).toBe("fresh-after-settle");
    expect(getMock).toHaveBeenCalledTimes(2);
  });

  it("keeps the newer value when an earlier in-flight response arrives late", async () => {
    const slowGate = deferred<Prompt.Text>();
    const fastGate = deferred<Prompt.Text>();
    let firstCall = true;
    const getMock = vi.fn(() => {
      if (firstCall) {
        firstCall = false;
        return slowGate.promise;
      }
      return fastGate.promise;
    });
    const manager = createManager(createApiClientMock(getMock));

    const staleRequest = manager.get("race-greet");
    await vi.waitFor(() => expect(getMock).toHaveBeenCalledTimes(1));

    // An update/invalidation lands while the first request is still in flight.
    cacheOf(manager).invalidate("race-greet");

    const freshRequest = manager.get("race-greet");
    await vi.waitFor(() => expect(getMock).toHaveBeenCalledTimes(2));

    // The newer request resolves first and writes the new value.
    fastGate.resolve(textPromptData("race-greet", "new-value"));
    const fresh = await freshRequest;
    expect(fresh.prompt).toBe("new-value");

    // The older request resolves late with stale content.
    slowGate.resolve(textPromptData("race-greet", "old-value"));
    const staleCallerValue = await staleRequest;
    expect(staleCallerValue.prompt).toBe("old-value");

    // The cache must retain the newer value.
    const cached = await manager.get("race-greet");
    expect(cached.prompt).toBe("new-value");
    expect(getMock).toHaveBeenCalledTimes(2);
  });

  it("propagates invalidation to the local index of another manager page", async () => {
    const getMock = vi.fn(async (name: string) =>
      textPromptData(name, `cohere-${name}`),
    );
    const apiClient = createApiClientMock(getMock);
    const pageOne = createManager(apiClient);
    const pageTwo = createManager(apiClient);

    await pageOne.get("cohere-greet");
    await pageTwo.get("cohere-greet");
    expect(getMock).toHaveBeenCalledTimes(1);

    cacheOf(pageOne).invalidate("cohere-greet");

    const refetchedByPageTwo = await pageTwo.get("cohere-greet");
    expect(refetchedByPageTwo.prompt).toBe("cohere-cohere-greet");
    expect(getMock).toHaveBeenCalledTimes(2);
  });

  it("serves stale entries while coalescing background revalidation", async () => {
    const staleClient = new TextPromptClient(
      textPromptData("swr-greet", "stale-value"),
    );
    const gate = deferred<Prompt.Text>();
    const getMock = vi.fn(() => gate.promise);
    const manager = createManager(createApiClientMock(getMock));

    // Seed an already-expired entry through the local/shared cache (negative
    // TTL makes the expiry deterministic regardless of clock granularity).
    cacheOf(manager).set("swr-greet", staleClient, -1);

    const [first, second] = await Promise.all([
      manager.get("swr-greet"),
      manager.get("swr-greet"),
    ]);
    expect(first.prompt).toBe("stale-value");
    expect(second.prompt).toBe("stale-value");

    await vi.waitFor(() => expect(getMock).toHaveBeenCalledTimes(1));

    gate.resolve(textPromptData("swr-greet", "fresh-value"));

    await vi.waitFor(async () => {
      const refreshed = await manager.get("swr-greet");
      expect(refreshed.prompt).toBe("fresh-value");
    });
    expect(getMock).toHaveBeenCalledTimes(1);
  });

  it("keeps fallback behavior when the fetch fails", async () => {
    vi.spyOn(getGlobalLogger(), "error").mockImplementation(() => {});
    const getMock = vi.fn().mockRejectedValue(new Error("network down"));
    const manager = createManager(createApiClientMock(getMock));

    const fallback = await manager.get("fallback-greet", {
      type: "text",
      fallback: "fallback-content",
    });

    expect(fallback).toBeInstanceOf(TextPromptClient);
    expect(fallback.prompt).toBe("fallback-content");
    expect(fallback.isFallback).toBe(true);

    await expect(manager.get("fallback-missing")).rejects.toThrow(
      "network down",
    );
  });

  it("invalidates the family after update and keeps sibling prompts cached", async () => {
    const getMock = vi.fn(async (name: string) =>
      textPromptData(name, `updated-${name}`),
    );
    const updateMock = vi
      .fn()
      .mockResolvedValue(textPromptData("update-greet", "updated-prompt", 1));
    const manager = createManager(createApiClientMock(getMock, { updateMock }));

    await manager.get("update-greet");
    await manager.get("update-greeting");

    await manager.update({
      name: "update-greet",
      version: 1,
      newLabels: ["production"],
    });

    expect(updateMock).toHaveBeenCalledWith(
      "update-greet",
      1,
      { newLabels: ["production"] },
      expect.any(Object),
    );

    await manager.get("update-greet");
    await manager.get("update-greeting");

    expect(getMock).toHaveBeenCalledTimes(3);
  });

  it("shares legacy flat keys between cache instances and cleans them by exact family", () => {
    const cacheOne = new LangfusePromptCache();
    const cacheTwo = new LangfusePromptCache();
    const promptClient = new TextPromptClient(
      textPromptData("legacy-greet", "legacy-value"),
    );

    // Simulate an entry written by an older SDK key shape.
    cacheOne.set("legacy-greet-label:production", promptClient);
    expect(
      cacheTwo.getIncludingExpired("legacy-greet-label:production")?.value,
    ).toBe(promptClient);

    cacheOne.set("legacy-greet-old", promptClient);

    cacheOne.invalidate("legacy-greet");

    expect(
      cacheTwo.getIncludingExpired("legacy-greet-label:production"),
    ).toBeNull();
    expect(cacheTwo.getIncludingExpired("legacy-greet-old")?.value).toBe(
      promptClient,
    );
  });
});
