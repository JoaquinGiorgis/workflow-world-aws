import type { KMSClient } from '@aws-sdk/client-kms';
import {
  mintedSpecVersion,
  type Queue,
  reenqueueActiveRuns,
  type World,
} from '@workflow/world';
import {
  type AwsClients,
  createClients,
  createKmsClient,
  destroyClients,
} from './clients.js';
import { type AwsWorldOptions, resolveConfig } from './config.js';
import {
  createKeyListResolver,
  toWorldKeyFunction,
  usesKms,
} from './encryption.js';
import { createSqsQueue } from './queue/index.js';
import type {
  SqsBatchResponse,
  SqsEventDeadline,
  SqsLambdaEvent,
} from './queue/lambda.js';
import { RecoveryGuard } from './recovery.js';
import {
  createStorage,
  MISSING_TABLE_INDEX_CODE,
  type RetryOptions,
  STORAGE_CAPABILITIES,
} from './storage/index.js';
import { debugLog, type WarnLog, warnLog } from './storage/log.js';
import { PayloadStore } from './storage/payloads.js';
import { Table } from './storage/table.js';
import { createStreamer } from './streams/index.js';

export interface CreateWorldOptions extends AwsWorldOptions {
  /**
   * SDK clients to use instead of creating them, for example clients with
   * custom middleware, instrumentation or credentials. The World does not
   * destroy clients it was given; `region` and `endpoint` still have to
   * describe where they point.
   */
  clients?: AwsClients;
  /**
   * How a write that loses a race with another writer of the same run is
   * retried: by default 40 attempts, the first two at once and then with
   * exponential backoff and full jitter capped at 250 ms, after which it
   * fails with a 503 `WorkflowWorldError`.
   */
  retry?: Partial<RetryOptions>;
}

/** The AWS World: a `World` whose optional queue methods are all there. */
export type AwsWorld = World &
  Required<Pick<Queue, 'queueBatch' | 'registerHandler' | 'registerRoute'>> & {
    /**
     * Recovers (re-enqueues the runs that have not ended) and then runs
     * the queue worker in this process. See {@link AwsWorld.recover}.
     */
    start(): Promise<void>;
    /**
     * Re-enqueues every run that has not ended, unless a process recovered
     * this table within `recoveryIntervalSeconds`. Resolves whether it
     * recovered. `start()` calls it; without a worker (Lambda mode) the
     * handler of `createSqsLambdaHandler()` does.
     */
    recover(): Promise<boolean>;
    /**
     * Lambda mode: delivers the records of an SQS event and answers the
     * ones to leave in the queue. Given a `deadline`, it starts no record
     * once less than its margin is left and reports the rest. Usually
     * through {@link createSqsLambdaHandler}.
     */
    handleSqsEvent(
      event: SqsLambdaEvent,
      deadline?: SqsEventDeadline
    ): Promise<SqsBatchResponse>;
    /**
     * Resolves once the idempotency keys of earlier sends are marked sent.
     * `queue()` answers before that write lands; a process about to be
     * frozen, such as a Lambda function that sends (starts runs, resumes
     * hooks) and is about to answer, awaits this first. `close()` and the
     * handler of `createSqsLambdaHandler()` wait for it already.
     */
    settled(): Promise<void>;
    close(): Promise<void>;
  };

/**
 * Creates the AWS World.
 *
 * Storage (runs, steps, events, hooks, VM snapshots) and streams live in
 * one DynamoDB table, the queue on two SQS standard queues (workflow and
 * step), and values too large for either in the S3 bucket, when one is
 * configured. `start()` re-enqueues the runs that have not ended and runs
 * the queue worker in this process.
 *
 * @param options - Explicit settings; anything left out is read from the
 *   `WORKFLOW_AWS_*` environment variables.
 */
export function createWorld(options: CreateWorldOptions = {}): AwsWorld {
  const config = resolveConfig(process.env, options);
  const clients = options.clients ?? createClients(config);
  // A KMS client only for a key list with kmsCiphertext entries, and only
  // if the caller gave none.
  const needsKms =
    config.encryptionKeys !== undefined && usesKms(config.encryptionKeys);
  const ownKms: KMSClient | undefined =
    needsKms && !clients.kms ? createKmsClient(config) : undefined;
  const kms = clients.kms ?? ownKms;
  const keyList =
    config.encryptionKeys !== undefined && config.encryptionKeys.length > 0
      ? createKeyListResolver(
          config.encryptionKeys,
          needsKms && kms
            ? {
                kms,
                ...(config.kmsKeyId !== undefined && {
                  keyId: config.kmsKeyId,
                }),
                ...(config.kmsEncryptionContext !== undefined && {
                  encryptionContext: config.kmsEncryptionContext,
                }),
              }
            : undefined
        )
      : undefined;
  // Unwraps the KMS keys now, in the background, so the first run does not
  // wait for KMS. A failure is only remembered until the next use tries
  // again: start() rejects with it, and in Lambda mode the delivery that
  // needs the key fails (and is redelivered) rather than store plaintext.
  keyList?.unwrapAll().catch(() => {});
  const getEncryptionKeyForRun = config.getEncryptionKeyForRun
    ? toWorldKeyFunction(config.getEncryptionKeyForRun)
    : keyList && toWorldKeyFunction(keyList.resolve);
  // Reads resolve payloads in S3 even without a bucket configured now.
  const payloads = new PayloadStore({
    s3: clients.s3,
    ...(config.bucket !== undefined && { bucket: config.bucket }),
  });
  const storage = createStorage({
    documents: clients.documents,
    tableName: config.tableName,
    payloads,
    ...(options.retry && { retry: options.retry }),
  });
  const streamer = createStreamer({
    table: new Table(clients.documents, config.tableName, payloads),
    pollIntervalMs: config.streamPollIntervalMs,
  });
  const queue = createSqsQueue({
    sqs: clients.sqs,
    documents: clients.documents,
    tableName: config.tableName,
    workflowQueueUrl: config.workflowQueueUrl,
    stepQueueUrl: config.stepQueueUrl,
    ...(config.endpoint !== undefined && { endpoint: config.endpoint }),
    ...(config.baseUrl !== undefined && { baseUrl: config.baseUrl }),
    concurrency: config.concurrency,
    visibilityTimeoutSeconds: config.visibilityTimeoutSeconds,
    pollWaitSeconds: config.pollWaitSeconds,
    shutdownGraceMs: config.shutdownGraceMs,
    payloads,
  });
  const guard = new RecoveryGuard(
    clients.documents,
    config.tableName,
    config.recoveryIntervalSeconds
  );
  let closing: Promise<void> | undefined;
  let starting: Promise<void> | undefined;
  let recovering: Promise<boolean> | undefined;

  // Recovery, as world-postgres does on start: every run that has not ended
  // gets a message, in case the one that would continue it was lost. A
  // duplicate costs a replay that finds nothing to do, so the eventually
  // consistent index read (a run created a moment ago may be missing, and
  // its own message is in SQS anyway) is fine. At most once per interval
  // per table (`recovery.ts`).
  const recover = () => {
    recovering ??= (async () => {
      const claim = await guard.claim();
      if (!claim) {
        debugLog('recovery skipped: the table was recovered recently', {
          tableName: config.tableName,
        });
        return false;
      }
      try {
        await reenqueueActiveRuns(storage.runs, queue.queue, 'world-aws');
      } catch (error) {
        await claim.release();
        throw error;
      }
      return true;
    })().finally(() => {
      recovering = undefined;
    });
    return recovering;
  };

  return {
    // Spec 9 runs are possible because the storage implements the in-band
    // fence they need; whether they are the default without
    // `WORKFLOW_SPEC_VERSION` is up to @workflow/world (5.2: spec 8, 5.4:
    // spec 9). `maxConcurrency` is not
    // declared: SQS standard queues cannot serialize a run's orchestrator
    // deliveries across processes (see `queue/consumer.ts`).
    specVersion: mintedSpecVersion(process.env, {
      inBandFence: STORAGE_CAPABILITIES.inBandFence,
    }),
    capabilities: STORAGE_CAPABILITIES,

    // Without keys the property is absent, which the runtime reads as
    // "store unencrypted".
    ...(getEncryptionKeyForRun && { getEncryptionKeyForRun }),

    ...storage,

    queueAuthMode: queue.queueAuthMode,
    getDeploymentId: queue.getDeploymentId,
    queue: queue.queue,
    queueBatch: queue.queueBatch,
    createQueueHandler: queue.createQueueHandler,
    registerHandler: queue.registerHandler,
    registerRoute: queue.registerRoute,
    handleSqsEvent: queue.handleSqsEvent,
    settled: queue.settled,

    streams: streamer.streams,

    recover,

    start() {
      // The KMS keys and recovery come before the worker starts: when either
      // fails (KMS access denied, a missing index, a throttled query),
      // start() rejects with no worker running, and the next start() tries
      // again. So a worker never starts without the keys of the runs it
      // picks up.
      starting ??= (async () => {
        await keyList?.unwrapAll();
        if (!queue.canStartWorker()) return;
        await recover();
        await queue.startWorker();
      })().finally(() => {
        starting = undefined;
      });
      return starting;
    },

    close() {
      // A start() or recover() in progress first, so its queries and sends
      // do not fail on destroyed clients. Then the queue: deliveries still
      // running in its grace period may read streams. The streams last, so
      // no reader outlives the clients.
      closing ??= (async () => {
        await Promise.allSettled([starting, recovering].filter(Boolean));
        await queue.close();
        await streamer.close();
        if (!options.clients) destroyClients(clients);
        ownKms?.destroy();
      })();
      return closing;
    },
  };
}

export default createWorld;

export interface SqsLambdaHandlerOptions {
  /**
   * The World to deliver with, or a function that creates it, called on
   * the first event. Default: `createWorld()` from the `WORKFLOW_AWS_*`
   * variables. Register the in-process handler on it
   * (`world.registerHandler('__wkf_workflow_', POST)` with the `POST` of
   * the app's built flow route), or deliveries go over HTTP to `baseUrl`.
   */
  world?: AwsWorld | (() => AwsWorld | Promise<AwsWorld>);
  /**
   * Whether the first event a process handles also runs `world.recover()`
   * (at most once per `recoveryIntervalSeconds` per table, across
   * processes). Default true: in Lambda mode nothing else recovers runs
   * whose next message was lost.
   */
  recover?: boolean;
  /**
   * Milliseconds of the invocation to keep for answering. Once fewer are
   * left (Lambda's `context.getRemainingTimeInMillis()`), the handler
   * starts no more records of the event and reports the rest in
   * `batchItemFailures`, without a backoff, so Lambda redelivers only them
   * after the queue's visibility timeout. Default 10000.
   */
  deadlineMarginMs?: number;
  /** @internal Test hook: where warnings go. Default `console.warn`. */
  log?: WarnLog;
}

/** The part of Lambda's context object the handler reads. */
export interface SqsLambdaContext {
  getRemainingTimeInMillis?(): number;
}

/** The default {@link SqsLambdaHandlerOptions.deadlineMarginMs}: 10 s. */
const DEFAULT_DEADLINE_MARGIN_MS = 10_000;

/**
 * Creates the handler of a Lambda function behind an SQS event source
 * mapping on the World's workflow and step queues. It answers
 * `{ batchItemFailures }`, so the mapping needs
 * `FunctionResponseTypes: ['ReportBatchItemFailures']`: without it Lambda
 * deletes every record of a batch whose function did not throw, failed
 * ones included. Give the queues a visibility timeout of at least the
 * function's timeout (AWS recommends six times it).
 *
 * ```ts
 * import { createSqsLambdaHandler, createWorld } from '@joaquingiorgis/world-aws';
 * import { POST } from './.well-known/workflow/v1/flow.mjs';
 *
 * const world = createWorld();
 * world.registerHandler('__wkf_workflow_', POST);
 * export const handler = createSqsLambdaHandler({ world });
 * ```
 */
export function createSqsLambdaHandler(
  options: SqsLambdaHandlerOptions = {}
): (
  event: SqsLambdaEvent,
  context?: SqsLambdaContext
) => Promise<SqsBatchResponse> {
  const marginMs = options.deadlineMarginMs ?? DEFAULT_DEADLINE_MARGIN_MS;
  if (!Number.isFinite(marginMs) || marginMs < 0) {
    throw new RangeError(
      `deadlineMarginMs must be a non-negative number of milliseconds, got ${String(marginMs)}`
    );
  }
  const log = options.log ?? warnLog;
  let world: Promise<AwsWorld> | undefined;
  let recovered = options.recover === false;

  const recoverOnce = async (target: AwsWorld) => {
    if (recovered) return;
    try {
      await target.recover();
      recovered = true;
    } catch (error) {
      const detail = {
        error: error instanceof Error ? error.message : String(error),
      };
      if (isPermanentFailure(error)) {
        // Every event would fail the same way; a new process tries again.
        recovered = true;
        log(
          'Could not recover the runs that have not ended; not trying again in this process',
          detail
        );
      } else {
        log(
          'Could not recover the runs that have not ended; trying again on the next event',
          detail
        );
      }
    }
  };

  return async (event, context) => {
    world ??= (async () => {
      const given = options.world;
      return typeof given === 'function' ? given() : (given ?? createWorld());
    })().catch((error: unknown) => {
      world = undefined;
      throw error;
    });
    const target = await world;
    const remaining = context?.getRemainingTimeInMillis;
    const deadline =
      typeof remaining === 'function'
        ? { remainingTimeMs: () => remaining.call(context), marginMs }
        : undefined;
    // Next to the records, so a long recovery does not hold them up.
    const recovery = recoverOnce(target);
    const response = await target.handleSqsEvent(event, deadline);
    await recovery;
    return response;
  };
}

const THROTTLING_ERRORS = new Set([
  'ThrottlingException',
  'ProvisionedThroughputExceededException',
  'RequestLimitExceeded',
  'TooManyRequestsException',
  'SlowDown',
]);

/**
 * Client errors that pass: credentials that expired (the SDK's provider
 * refreshes them on the next call) and a request signed too long ago or
 * with a skewed clock (the SDK corrects its clock offset).
 */
const PASSING_CLIENT_ERRORS = new Set([
  'RequestExpired',
  'TokenRefreshRequired',
  'RequestTimeTooSkewed',
]);

/**
 * Whether a failed recovery would fail again on the next event: a missing
 * index, or an AWS client error (access denied, a validation error) that
 * is neither throttling nor expired credentials.
 */
function isPermanentFailure(error: unknown): boolean {
  const { code, name, $fault, $metadata, $retryable } = (error ?? {}) as {
    code?: unknown;
    name?: unknown;
    $fault?: unknown;
    $metadata?: { httpStatusCode?: number };
    $retryable?: { throttling?: boolean };
  };
  if (code === MISSING_TABLE_INDEX_CODE) return true;
  const status = $metadata?.httpStatusCode;
  if (
    $retryable?.throttling ||
    (typeof name === 'string' &&
      (THROTTLING_ERRORS.has(name) ||
        PASSING_CLIENT_ERRORS.has(name) ||
        name.startsWith('ExpiredToken'))) ||
    status === 429
  ) {
    return false;
  }
  return (
    $fault === 'client' ||
    (status !== undefined && status >= 400 && status < 500)
  );
}

export { type AwsClients, createClients, destroyClients } from './clients.js';
export {
  type AwsWorldConfig,
  AwsWorldConfigError,
  type AwsWorldOptions,
  resolveConfig,
} from './config.js';
export type {
  AwsEncryptionKeyEntry,
  GetEncryptionKeyForRun,
} from './encryption.js';
export {
  DEFAULT_MAX_RECEIVE_COUNT,
  DEPLOYMENT_ID,
  type SqsQueue,
  type SqsQueueOptions,
} from './queue/index.js';
export type {
  SqsBatchResponse,
  SqsEventDeadline,
  SqsLambdaEvent,
  SqsLambdaRecord,
} from './queue/lambda.js';
export {
  MAX_ITEM_BYTES,
  MISSING_TABLE_INDEX_CODE,
  MissingTableIndexError,
  PAYLOAD_BUCKET_NOT_FOUND_CODE,
  PAYLOAD_TOO_LARGE_CODE,
  PayloadBucketError,
  PayloadTooLargeError,
  type RetryOptions,
} from './storage/index.js';
