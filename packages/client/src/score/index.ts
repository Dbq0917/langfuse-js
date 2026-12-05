import {
  LangfuseAPIClient,
  getEnv,
  generateUUID,
  ScoreBody,
  getGlobalLogger,
  LogLevel,
  safeSetTimeout,
  LangfuseAPITimeoutError,
  type CreateScoreRequest,
  type CreateScoresResponse,
  type CreateScoreBatchResults,
} from "@langfuse/core";
import { Span, trace } from "@opentelemetry/api";

import {
  ScoreBuffer,
  type ScoreBufferConfig,
  type ScoreBufferOptions,
} from "./buffer.js";

export * from "./buffer.js";

type ScoreInput = ScoreBody & {
  /**
   * ISO 8601 timestamp of the score. Defaults to the time the score is queued.
   * To update an existing score, send it again with the same `id` and
   * `timestamp`.
   */
  timestamp?: string;
};

const MAX_QUEUE_SIZE = 100_000; // prevent memory leaks
const MAX_BATCH_SIZE = 100;
const MAX_BATCH_ATTEMPTS_ON_TIMEOUT = 2;

function getPositiveEnvNumber(name: Parameters<typeof getEnv>[0]) {
  const raw = getEnv(name);
  if (!raw) {
    return undefined;
  }

  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? value : undefined;
}

function resolveScoreBufferOptions(
  config: ScoreBufferConfig | undefined,
): ScoreBufferOptions | undefined {
  if (config === false) {
    return undefined;
  }

  const envDirectory =
    getEnv("LANGFUSE_SCORE_BUFFER_PATH") ??
    getEnv("LANGFUSE_SCORE_BUFFER_DIR") ??
    getEnv("LANGFUSE_SCORE_BUFFER_DIRECTORY");
  const envLockTimeoutMs = getPositiveEnvNumber(
    "LANGFUSE_SCORE_BUFFER_LOCK_TIMEOUT_MS",
  );
  const envRetryIntervalMs = getPositiveEnvNumber(
    "LANGFUSE_SCORE_BUFFER_RETRY_INTERVAL_MS",
  );

  if (typeof config === "string") {
    return {
      directory: config,
      lockTimeoutMs: envLockTimeoutMs,
      retryIntervalMs: envRetryIntervalMs,
    };
  }

  if (config === true || config === undefined) {
    return envDirectory
      ? {
          directory: envDirectory,
          lockTimeoutMs: envLockTimeoutMs,
          retryIntervalMs: envRetryIntervalMs,
        }
      : undefined;
  }

  return {
    directory: config.directory ?? config.path ?? config.dir ?? envDirectory,
    lockTimeoutMs: config.lockTimeoutMs ?? envLockTimeoutMs,
    retryIntervalMs: config.retryIntervalMs ?? envRetryIntervalMs,
  };
}

function isPartialBatchResult(
  response: CreateScoresResponse | undefined,
): response is CreateScoreBatchResults {
  return (
    typeof response === "object" &&
    response !== null &&
    "rejected" in response &&
    "errors" in response
  );
}

function getScoreValidationError(data: unknown): string | undefined {
  if (typeof data !== "object" || data === null) {
    return "score data must be an object";
  }

  const { name, value } = data as Partial<ScoreBody>;
  if (typeof name !== "string" || name.length === 0) {
    return "'name' must be a non-empty string";
  }

  const isValidValue =
    typeof value === "string" ||
    (typeof value === "number" && Number.isFinite(value));
  if (!isValidValue) {
    return `'value' of score '${name}' must be a finite number or a string`;
  }

  return undefined;
}

/**
 * Manager for creating and batching scores in Langfuse.
 *
 * The ScoreManager handles automatic batching and flushing of scores
 * to optimize API usage. Scores are automatically sent when the queue reaches
 * a certain size or after a time interval.
 *
 * @public
 */
export class ScoreManager {
  private apiClient: LangfuseAPIClient;
  private scoreQueue: CreateScoreRequest[] = [];
  private flushPromise: Promise<void> | null = null;
  private flushTimer: any = null;
  private scoreBuffer: ScoreBuffer | null;
  private bufferMonitorTimer: any = null;
  private flushAtCount: number;
  private flushIntervalSeconds: number;
  private timeoutSeconds: number | undefined;
  private shuttingDown = false;

  /**
   * Creates a new ScoreManager instance.
   *
   * @param params - Configuration object containing the API client and the
   *   per-request timeout in seconds for score requests
   * @internal
   */
  constructor(params: {
    apiClient: LangfuseAPIClient;
    timeoutSeconds?: number;
    scoreBuffer?: ScoreBufferConfig;
    scoreBufferPath?: string;
    scoreBufferDirectory?: string;
  }) {
    this.apiClient = params.apiClient;
    this.timeoutSeconds = params.timeoutSeconds;

    const envFlushAtCount = getEnv("LANGFUSE_FLUSH_AT");
    const envFlushIntervalSeconds = getEnv("LANGFUSE_FLUSH_INTERVAL");

    this.flushAtCount = envFlushAtCount ? Number(envFlushAtCount) : 10;
    this.flushIntervalSeconds = envFlushIntervalSeconds
      ? Number(envFlushIntervalSeconds)
      : 1;

    const scoreBufferOptions = resolveScoreBufferOptions(
      params.scoreBuffer ??
        params.scoreBufferPath ??
        params.scoreBufferDirectory,
    );
    if (scoreBufferOptions) {
      try {
        this.scoreBuffer = new ScoreBuffer(scoreBufferOptions);
        this.scheduleBufferMonitor(0);
      } catch (err) {
        this.scoreBuffer = null;
        this.logger.error("Failed to initialize local score buffer:", err);
      }
    } else {
      this.scoreBuffer = null;
    }
  }

  get logger() {
    return getGlobalLogger();
  }

  /**
   * Creates a new score and adds it to the processing queue.
   *
   * Scores are queued and sent in batches for efficiency. The score will be
   * automatically sent when the queue reaches the flush threshold or after
   * the flush interval expires.
   *
   * This method never throws. Invalid scores (missing or empty `name`, or a
   * `value` that is neither a finite number nor a string) are logged at error
   * level and dropped. Unexpected errors are logged as well.
   *
   * @param data - The score data to create
   *
   * @example
   * ```typescript
   * langfuse.score.create({
   *   name: "quality",
   *   value: 0.85,
   *   traceId: "trace-123",
   *   comment: "High quality response"
   * });
   * ```
   */
  public create(data: ScoreInput): void {
    try {
      this.enqueue(data);
    } catch (err) {
      this.logger.error("Failed to create score. Dropping score.", err);
    }
  }

  private enqueue(data: ScoreInput): void {
    const validationError = getScoreValidationError(data);
    if (validationError) {
      this.logger.error(`Invalid score: ${validationError}. Dropping score.`);

      return;
    }

    const score = {
      ...data,
      id: data.id ?? generateUUID(),
      environment: data.environment ?? getEnv("LANGFUSE_TRACING_ENVIRONMENT"),
      timestamp: data.timestamp ?? new Date().toISOString(),
    } as CreateScoreRequest;

    if (this.scoreQueue.length >= MAX_QUEUE_SIZE) {
      this.logger.error(
        `Score queue is at max size ${MAX_QUEUE_SIZE}. Dropping score.`,
      );
      return;
    }

    if (this.logger.isLevelEnabled(LogLevel.DEBUG)) {
      this.logger.debug(
        "Adding score to queue:\n",
        JSON.stringify(score, null, 2),
      );
    }

    if (this.scoreBuffer) {
      try {
        this.scoreBuffer.enqueue(score);
      } catch (err) {
        this.logger.error(
          "Failed to persist score in local buffer. Dropping score.",
          err,
        );
        return;
      }
    }

    this.scoreQueue.push(score);

    if (this.scoreQueue.length >= this.flushAtCount) {
      this.flushPromise = this.flush();
    } else if (!this.flushTimer) {
      this.flushTimer = safeSetTimeout(() => {
        this.flushPromise = this.flush();
      }, this.flushIntervalSeconds * 1_000);
    }
  }

  /**
   * Creates a score for a specific observation using its OpenTelemetry span.
   *
   * This method automatically extracts the trace ID and observation ID from
   * the provided span context.
   *
   * @param observation - Object containing the OpenTelemetry span
   * @param data - Score data (traceId and observationId will be auto-populated)
   *
   * @example
   * ```typescript
   * import { startSpan } from '@langfuse/tracing';
   *
   * const span = startSpan({ name: "my-operation" });
   * langfuse.score.observation(
   *   { otelSpan: span },
   *   { name: "accuracy", value: 0.92 }
   * );
   * ```
   */
  public observation(
    observation: { otelSpan: Span },
    data: Omit<
      ScoreInput,
      "traceId" | "sessionId" | "observationId" | "datasetRunId"
    >,
  ) {
    try {
      const { spanId, traceId } = observation.otelSpan.spanContext();

      this.create({
        ...data,
        traceId,
        observationId: spanId,
      });
    } catch (err) {
      this.logger.error("Failed to score observation. Dropping score.", err);
    }
  }

  /**
   * Creates a score for a trace using an OpenTelemetry span.
   *
   * This method automatically extracts the trace ID from the provided
   * span context and creates a trace-level score.
   *
   * @param observation - Object containing the OpenTelemetry span
   * @param data - Score data (traceId will be auto-populated)
   *
   * @example
   * ```typescript
   * import { startSpan } from '@langfuse/tracing';
   *
   * const span = startSpan({ name: "my-operation" });
   * langfuse.score.trace(
   *   { otelSpan: span },
   *   { name: "overall_quality", value: 0.88 }
   * );
   * ```
   */
  public trace(
    observation: { otelSpan: Span },
    data: Omit<
      ScoreInput,
      "traceId" | "sessionId" | "observationId" | "datasetRunId"
    >,
  ) {
    try {
      const { traceId } = observation.otelSpan.spanContext();

      this.create({
        ...data,
        traceId,
      });
    } catch (err) {
      this.logger.error("Failed to score trace. Dropping score.", err);
    }
  }

  /**
   * Creates a score for the currently active observation.
   *
   * This method automatically detects the active OpenTelemetry span and
   * creates an observation-level score. If no active span is found,
   * a warning is logged and the operation is skipped.
   *
   * @param data - Score data (traceId and observationId will be auto-populated)
   *
   * @example
   * ```typescript
   * import { startActiveSpan } from '@langfuse/tracing';
   *
   * startActiveSpan({ name: "my-operation" }, (span) => {
   *   // Inside the active span
   *   langfuse.score.activeObservation({
   *     name: "relevance",
   *     value: 0.95
   *   });
   * });
   * ```
   */
  public activeObservation(
    data: Omit<
      ScoreInput,
      "traceId" | "sessionId" | "observationId" | "datasetRunId"
    >,
  ) {
    try {
      const currentOtelSpan = trace.getActiveSpan();
      if (!currentOtelSpan) {
        this.logger.warn("No active span in context to score.");

        return;
      }

      const { spanId, traceId } = currentOtelSpan.spanContext();

      this.create({
        ...data,
        traceId,
        observationId: spanId,
      });
    } catch (err) {
      this.logger.error(
        "Failed to score active observation. Dropping score.",
        err,
      );
    }
  }

  /**
   * Creates a score for the currently active trace.
   *
   * This method automatically detects the active OpenTelemetry span and
   * creates a trace-level score. If no active span is found,
   * a warning is logged and the operation is skipped.
   *
   * @param data - Score data (traceId will be auto-populated)
   *
   * @example
   * ```typescript
   * import { startActiveSpan } from '@langfuse/tracing';
   *
   * startActiveSpan({ name: "my-operation" }, (span) => {
   *   // Inside the active span
   *   langfuse.score.activeTrace({
   *     name: "user_satisfaction",
   *     value: 4,
   *     comment: "User rated 4 out of 5 stars"
   *   });
   * });
   * ```
   */
  public activeTrace(
    data: Omit<
      ScoreInput,
      "traceId" | "sessionId" | "observationId" | "datasetRunId"
    >,
  ) {
    try {
      const currentOtelSpan = trace.getActiveSpan();
      if (!currentOtelSpan) {
        this.logger.warn("No active span in context to score trace.");

        return;
      }

      const { traceId } = currentOtelSpan.spanContext();

      this.create({
        ...data,
        traceId,
      });
    } catch (err) {
      this.logger.error("Failed to score active trace. Dropping score.", err);
    }
  }

  /**
   * Sends one batch to `POST /api/public/scores`. The API client does not
   * retry requests that time out, so a timed-out batch is sent once more
   * before its scores are dropped. A partially accepted batch (HTTP 207) is
   * not retried: the rejected scores failed validation and would fail again.
   */
  private async sendBatch(batch: CreateScoreRequest[]): Promise<boolean> {
    for (let attempt = 1; ; attempt++) {
      try {
        const res = await this.apiClient.scores.create(batch, {
          timeoutInSeconds: this.timeoutSeconds,
        });
        if (isPartialBatchResult(res) && res.rejected > 0) {
          this.logger.error(
            `Langfuse rejected ${res.rejected} of ${batch.length} scores in batch:`,
            res.errors,
          );
          return res.rejected === 0;
        }

        return true;
      } catch (err) {
        if (
          err instanceof LangfuseAPITimeoutError &&
          attempt < MAX_BATCH_ATTEMPTS_ON_TIMEOUT
        ) {
          this.logger.warn("Score batch request timed out. Retrying once.");
          continue;
        }

        this.logger.error("Failed to export score batch:", err);

        return false;
      }
    }
  }

  private async handleFlush() {
    try {
      if (this.flushTimer) {
        clearTimeout(this.flushTimer);
        this.flushTimer = null;
      }

      if (this.scoreBuffer) {
        do {
          await this.handleBufferedFlush();
        } while (this.scoreQueue.length > 0);
        return;
      }

      const promises: Promise<void>[] = [];

      while (this.scoreQueue.length > 0) {
        const batch = this.scoreQueue.splice(0, MAX_BATCH_SIZE);

        promises.push(this.sendBatch(batch).then(() => undefined));
      }

      await Promise.all(promises);
    } catch (err) {
      this.logger.error("Error flushing Score Manager: ", err);
    } finally {
      this.flushPromise = null;
    }
  }

  private async handleBufferedFlush(): Promise<void> {
    const scoreBuffer = this.scoreBuffer;
    if (!scoreBuffer) {
      return;
    }

    // Local queue entries are already durable on disk. Clearing the in-memory
    // queue lets newly created scores schedule their own normal flush cycle
    // while this drain is in progress.
    this.scoreQueue = [];

    const lock = scoreBuffer.acquireLock();
    if (!lock) {
      return;
    }

    try {
      scoreBuffer.cleanupCommitted();
      const pendingScores = scoreBuffer.readPending();
      if (pendingScores.length === 0) {
        return;
      }

      const batches = [];
      for (let i = 0; i < pendingScores.length; i += MAX_BATCH_SIZE) {
        batches.push(pendingScores.slice(i, i + MAX_BATCH_SIZE));
      }

      await Promise.all(
        batches.map(async (batch) => {
          const accepted = await this.sendBatch(
            batch.map((record) => record.score),
          );
          if (accepted) {
            scoreBuffer.commitBatch(batch);
          }
        }),
      );
    } finally {
      lock.release();
    }
  }

  private scheduleBufferMonitor(delayMs?: number) {
    if (!this.scoreBuffer || this.bufferMonitorTimer || this.shuttingDown) {
      return;
    }

    this.bufferMonitorTimer = safeSetTimeout(() => {
      this.bufferMonitorTimer = null;
      if (this.shuttingDown) {
        return;
      }

      const run = async () => {
        // If this process has newly queued scores, its normal flush timer owns
        // the batching window. The monitor only picks up abandoned backlog.
        if (this.scoreQueue.length === 0 && this.scoreBuffer?.hasPending()) {
          await this.flush();
        }
      };

      void run().finally(() => {
        this.scheduleBufferMonitor();
      });
    }, delayMs ?? this.scoreBuffer.retryIntervalMs);
  }

  /**
   * Flushes all pending scores to the Langfuse API.
   *
   * This method ensures all queued scores are sent immediately rather than
   * waiting for the automatic flush interval or batch size threshold.
   *
   * @returns Promise that resolves when all pending scores have been sent
   *
   * @example
   * ```typescript
   * langfuse.score.create({ name: "quality", value: 0.8 });
   * await langfuse.score.flush(); // Ensures the score is sent immediately
   * ```
   */
  public async flush() {
    return this.flushPromise ?? this.handleFlush();
  }

  /**
   * Gracefully shuts down the score manager by flushing all pending scores.
   *
   * This method should be called before your application exits to ensure
   * all score data is sent to Langfuse.
   *
   * @returns Promise that resolves when shutdown is complete
   *
   * @example
   * ```typescript
   * // Before application exit
   * await langfuse.score.shutdown();
   * ```
   */
  public async shutdown() {
    this.shuttingDown = true;
    if (this.bufferMonitorTimer) {
      clearTimeout(this.bufferMonitorTimer);
      this.bufferMonitorTimer = null;
    }
    await this.flush();
  }
}
