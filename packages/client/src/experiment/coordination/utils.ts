/**
 * Environment-neutral helpers for the coordination kernel. No Node built-ins
 * are imported so the module stays usable in browsers and edge runtimes.
 *
 * @public
 */

import type { EvaluationErrorInfo } from "./types.js";

/**
 * Creates a random fencing token. Uses the platform UUID generator when
 * available and falls back to a time + random string otherwise.
 *
 * @public
 */
export function createToken(): string {
  const cryptoGlobal = globalThis as {
    crypto?: { randomUUID?: () => string };
  };
  if (typeof cryptoGlobal.crypto?.randomUUID === "function") {
    try {
      return cryptoGlobal.crypto.randomUUID();
    } catch {
      // Fall through to the non-crypto path.
    }
  }
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}-${Math.random()
    .toString(36)
    .slice(2, 10)}`;
}

/**
 * Builds a descriptive default worker id that includes the process pid and
 * hostname when the Node-style globals are present.
 *
 * @public
 */
export function defaultWorkerId(): string {
  const nodeGlobal = globalThis as {
    process?: { pid?: number; env?: Record<string, string | undefined> };
  };
  const pid = nodeGlobal.process?.pid;
  const host = nodeGlobal.process?.env?.HOSTNAME;
  const parts = ["worker"];
  if (host) {
    parts.push(host.replace(/[^a-zA-Z0-9_.-]+/g, "_").slice(0, 32));
  }
  if (typeof pid === "number") {
    parts.push(String(pid));
  }
  parts.push(createToken().slice(0, 8));
  return parts.join("-");
}

/**
 * Normalizes a thrown value into serializable error info.
 *
 * @public
 */
export function toErrorInfo(error: unknown, at: number): EvaluationErrorInfo {
  if (error instanceof Error) {
    return {
      name: error.name || "Error",
      message: error.message,
      stack: error.stack,
      at,
    };
  }
  return { name: "Error", message: String(error), at };
}

/**
 * Promise-based sleep that works with the global timer types.
 *
 * @public
 */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}
