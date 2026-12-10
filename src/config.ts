import {
  type AwsEncryptionKeyEntry,
  encryptionKeyProblems,
  type GetEncryptionKeyForRun,
  parseEncryptionKeysEnv,
  usesKms,
} from './encryption.js';

/**
 * Configuration for the AWS World.
 *
 * Every field can be passed to `createWorld()` directly. Fields left out fall
 * back to the `WORKFLOW_AWS_*` environment variables. AWS credentials are not
 * part of the config: the SDK's default provider chain resolves them.
 */
export interface AwsWorldConfig {
  /** AWS region, for example `us-east-1`. Env: `WORKFLOW_AWS_REGION`. */
  region: string;
  /** DynamoDB table holding every entity. Env: `WORKFLOW_AWS_TABLE`. */
  tableName: string;
  /** SQS queue for workflow messages. Env: `WORKFLOW_AWS_WORKFLOW_QUEUE_URL`. */
  workflowQueueUrl: string;
  /** SQS queue for step messages. Env: `WORKFLOW_AWS_STEP_QUEUE_URL`. */
  stepQueueUrl: string;
  /**
   * S3 bucket for payloads over the DynamoDB item limit. Optional: without
   * it, oversized payloads fail with a clear error. Env: `WORKFLOW_AWS_BUCKET`.
   */
  bucket?: string;
  /**
   * Endpoint override for every client, for LocalStack or moto (for example
   * `http://localhost:4566`). Env: `WORKFLOW_AWS_ENDPOINT`.
   */
  endpoint?: string;
  /**
   * Base URL of the app the queue delivers messages to over HTTP, when no
   * in-process handler is registered (`registerHandler`), for example
   * `http://localhost:3000`. Unset: `WORKFLOW_LOCAL_BASE_URL`, then
   * `http://localhost:$PORT`, read at each delivery.
   * Env: `WORKFLOW_AWS_BASE_URL`.
   */
  baseUrl?: string;
  /**
   * Messages each queue (workflow, step) runs at once in worker mode.
   * Env: `WORKFLOW_AWS_CONCURRENCY`.
   */
  concurrency: number;
  /**
   * SQS visibility timeout of a received message, in seconds, renewed while
   * its handler runs. Env: `WORKFLOW_AWS_VISIBILITY_TIMEOUT_SECONDS`.
   */
  visibilityTimeoutSeconds: number;
  /**
   * How long `close()` waits for running handlers, in milliseconds.
   * Env: `WORKFLOW_AWS_SHUTDOWN_GRACE_MS`.
   */
  shutdownGraceMs: number;
  /**
   * Long polling wait of each ReceiveMessage, in seconds (0-20).
   * Env: `WORKFLOW_AWS_POLL_WAIT_SECONDS`.
   */
  pollWaitSeconds: number;
  /**
   * Poll interval for live stream reads, in milliseconds.
   * Env: `WORKFLOW_AWS_STREAM_POLL_INTERVAL_MS`.
   */
  streamPollIntervalMs: number;
  /**
   * Startup recovery (re-enqueueing the runs that have not ended) runs at
   * most once per this many seconds per table, across processes: a
   * process that starts within it after another one recovered skips it.
   * 0 recovers on every start. Env: `WORKFLOW_AWS_RECOVERY_INTERVAL_SECONDS`.
   */
  recoveryIntervalSeconds: number;
  /**
   * Root keys for the runtime's end-to-end encryption of workflow data
   * (inputs, outputs, errors, hook payloads and metadata, stream chunks).
   * Each run uses the newest entry whose `from` is at or before the run's
   * creation time and derives its own key from that entry's root key with
   * HKDF. Runs created before the oldest entry, or under an entry with a
   * `null` key, are stored unencrypted, so a new entry's `from` has to be
   * later than the time every process has loaded it. A root key is given in
   * the clear (`key`) or wrapped by AWS KMS (`kmsCiphertext`).
   *
   * Env: `WORKFLOW_AWS_ENCRYPTION_KEYS`, a JSON array of entries with base64
   * keys. Unset or empty: no encryption. Can't be combined with
   * `getEncryptionKeyForRun`.
   */
  encryptionKeys?: AwsEncryptionKeyEntry[];
  /**
   * The KMS key the `kmsCiphertext` entries were encrypted under (key id,
   * ARN or alias), passed as `KeyId` to `Decrypt` so a blob of any other key
   * is refused. Optional. Env: `WORKFLOW_AWS_KMS_KEY_ID`.
   */
  kmsKeyId?: string;
  /**
   * The encryption context the `kmsCiphertext` entries were encrypted with,
   * passed to every `Decrypt`. Env: `WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT`, a
   * JSON object of string values.
   */
  kmsEncryptionContext?: Record<string, string>;
  /**
   * Resolves each run's 32-byte encryption key, or `undefined` to store the
   * run unencrypted, for key schemes `encryptionKeys` doesn't cover. Every
   * process must return the same key for a run, and the runtime calls it
   * several times per delivery, so cache any I/O it does. Errors fail the
   * operation that needed the key. No variable; can't be combined with
   * `encryptionKeys` or `WORKFLOW_AWS_ENCRYPTION_KEYS`.
   */
  getEncryptionKeyForRun?: GetEncryptionKeyForRun;
}

export type AwsWorldOptions = Partial<AwsWorldConfig>;

export const ENV = {
  region: 'WORKFLOW_AWS_REGION',
  tableName: 'WORKFLOW_AWS_TABLE',
  workflowQueueUrl: 'WORKFLOW_AWS_WORKFLOW_QUEUE_URL',
  stepQueueUrl: 'WORKFLOW_AWS_STEP_QUEUE_URL',
  bucket: 'WORKFLOW_AWS_BUCKET',
  endpoint: 'WORKFLOW_AWS_ENDPOINT',
  baseUrl: 'WORKFLOW_AWS_BASE_URL',
  kmsKeyId: 'WORKFLOW_AWS_KMS_KEY_ID',
} as const;

export const ENCRYPTION_KEYS_ENV = 'WORKFLOW_AWS_ENCRYPTION_KEYS';
export const KMS_ENCRYPTION_CONTEXT_ENV = 'WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT';

export const NUMBER_ENV = {
  concurrency: 'WORKFLOW_AWS_CONCURRENCY',
  visibilityTimeoutSeconds: 'WORKFLOW_AWS_VISIBILITY_TIMEOUT_SECONDS',
  shutdownGraceMs: 'WORKFLOW_AWS_SHUTDOWN_GRACE_MS',
  pollWaitSeconds: 'WORKFLOW_AWS_POLL_WAIT_SECONDS',
  streamPollIntervalMs: 'WORKFLOW_AWS_STREAM_POLL_INTERVAL_MS',
  recoveryIntervalSeconds: 'WORKFLOW_AWS_RECOVERY_INTERVAL_SECONDS',
} as const;

export const DEFAULTS = {
  concurrency: 10,
  visibilityTimeoutSeconds: 60,
  shutdownGraceMs: 30_000,
  pollWaitSeconds: 20,
  streamPollIntervalMs: 250,
  recoveryIntervalSeconds: 900,
} as const;

/**
 * The longest `experimental_minRetention` a hook may ask for, in days. Not
 * an option: the storage reads it when a hook is created, and
 * {@link resolveConfig} validates it up front.
 */
const HOOK_RETENTION_LIMIT_ENV = 'WORKFLOW_AWS_HOOK_RETENTION_LIMIT_DAYS';
const DEFAULT_HOOK_RETENTION_LIMIT_DAYS = 30;

/**
 * {@link HOOK_RETENTION_LIMIT_ENV} in days: 30 when unset or empty,
 * `undefined` when it is not a positive number.
 */
export function hookRetentionLimitDays(env: Env): number | undefined {
  const raw = env[HOOK_RETENTION_LIMIT_ENV]?.trim();
  if (raw === undefined || raw === '') return DEFAULT_HOOK_RETENTION_LIMIT_DAYS;
  const days = Number(raw);
  return Number.isFinite(days) && days > 0 ? days : undefined;
}

/** The problem with an invalid {@link HOOK_RETENTION_LIMIT_ENV}. */
export function hookRetentionLimitProblem(env: Env): string {
  return `${HOOK_RETENTION_LIMIT_ENV} must be a positive number, got ${JSON.stringify(env[HOOK_RETENTION_LIMIT_ENV]?.trim())}`;
}

/** The longest recovery interval: 30 days. */
const MAX_RECOVERY_INTERVAL_SECONDS = 30 * 24 * 3600;

/** SQS caps a visibility timeout at 12 hours. */
const MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200;
/** SQS caps a long polling wait at 20 seconds. */
const MAX_POLL_WAIT_SECONDS = 20;

const REGION_PATTERN = /^[a-z]{2}(-[a-z]+)+-\d+$/;
const TABLE_NAME_PATTERN = /^[a-zA-Z0-9_.-]{3,255}$/;
const BUCKET_PATTERN = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;

/** Thrown by {@link resolveConfig} with every problem it found, one per line. */
export class AwsWorldConfigError extends Error {
  readonly problems: readonly string[];

  constructor(problems: string[]) {
    super(
      `Invalid AWS World configuration:\n${problems
        .map((problem) => `  - ${problem}`)
        .join('\n')}`
    );
    this.name = 'AwsWorldConfigError';
    this.problems = problems;
  }
}

type Env = Record<string, string | undefined>;

/**
 * Builds a validated {@link AwsWorldConfig} from explicit options, falling
 * back to `WORKFLOW_AWS_*` variables in `env`. Empty strings count as unset.
 *
 * @throws {AwsWorldConfigError} listing every missing or invalid value.
 */
export function resolveConfig(
  env: Env = process.env,
  options: AwsWorldOptions = {}
): AwsWorldConfig {
  const problems: string[] = [];

  const pick = (key: keyof typeof ENV): string | undefined => {
    const explicit = options[key];
    if (typeof explicit === 'string' && explicit.trim() !== '') {
      return explicit.trim();
    }
    const fromEnv = env[ENV[key]];
    return fromEnv !== undefined && fromEnv.trim() !== ''
      ? fromEnv.trim()
      : undefined;
  };

  const required = (key: keyof typeof ENV, description: string): string => {
    const value = pick(key);
    if (value === undefined) {
      problems.push(
        `${description} is required: pass \`${key}\` or set ${ENV[key]}`
      );
      return '';
    }
    return value;
  };

  const region = required('region', 'AWS region');
  if (region && !REGION_PATTERN.test(region)) {
    problems.push(
      `${ENV.region} "${region}" is not an AWS region name such as "us-east-1"`
    );
  }

  const tableName = required('tableName', 'DynamoDB table name');
  if (tableName && !TABLE_NAME_PATTERN.test(tableName)) {
    problems.push(
      `${ENV.tableName} "${tableName}" must be 3-255 characters of letters, digits, "_", "-" or "."`
    );
  }

  const workflowQueueUrl = required('workflowQueueUrl', 'Workflow queue URL');
  checkUrl(workflowQueueUrl, ENV.workflowQueueUrl, problems);

  const stepQueueUrl = required('stepQueueUrl', 'Step queue URL');
  checkUrl(stepQueueUrl, ENV.stepQueueUrl, problems);

  if (workflowQueueUrl && stepQueueUrl && workflowQueueUrl === stepQueueUrl) {
    problems.push(
      `${ENV.workflowQueueUrl} and ${ENV.stepQueueUrl} must be different queues`
    );
  }

  const bucket = pick('bucket');
  if (bucket !== undefined && !BUCKET_PATTERN.test(bucket)) {
    problems.push(
      `${ENV.bucket} "${bucket}" is not a valid S3 bucket name (3-63 lowercase letters, digits, "." or "-")`
    );
  }

  const endpoint = pick('endpoint');
  if (endpoint !== undefined) {
    checkUrl(endpoint, ENV.endpoint, problems);
  }

  const baseUrl = pick('baseUrl');
  if (baseUrl !== undefined) {
    checkUrl(baseUrl, ENV.baseUrl, problems);
  }

  const number = (key: keyof typeof DEFAULTS, min: number, max: number) =>
    integerOption(env, options, key, min, max, problems);
  const concurrency = number('concurrency', 1, Number.MAX_SAFE_INTEGER);
  // A received message must stay invisible for at least a second while its
  // handler runs; zero would hand it to every poller at once.
  const visibilityTimeoutSeconds = number(
    'visibilityTimeoutSeconds',
    1,
    MAX_VISIBILITY_TIMEOUT_SECONDS
  );
  const shutdownGraceMs = number('shutdownGraceMs', 0, Number.MAX_SAFE_INTEGER);
  const pollWaitSeconds = number('pollWaitSeconds', 0, MAX_POLL_WAIT_SECONDS);
  const streamPollIntervalMs = number(
    'streamPollIntervalMs',
    1,
    Number.MAX_SAFE_INTEGER
  );
  const recoveryIntervalSeconds = number(
    'recoveryIntervalSeconds',
    0,
    MAX_RECOVERY_INTERVAL_SECONDS
  );
  if (hookRetentionLimitDays(env) === undefined) {
    problems.push(hookRetentionLimitProblem(env));
  }

  const encryption = encryptionSettings(
    env,
    options,
    pick('kmsKeyId'),
    problems
  );

  if (problems.length > 0) {
    throw new AwsWorldConfigError(problems);
  }

  return {
    region,
    tableName,
    workflowQueueUrl,
    stepQueueUrl,
    ...(bucket !== undefined && { bucket }),
    ...(endpoint !== undefined && { endpoint }),
    ...(baseUrl !== undefined && { baseUrl }),
    concurrency,
    visibilityTimeoutSeconds,
    shutdownGraceMs,
    pollWaitSeconds,
    streamPollIntervalMs,
    recoveryIntervalSeconds,
    ...encryption,
  };
}

type EncryptionSettings = Pick<
  AwsWorldConfig,
  | 'encryptionKeys'
  | 'kmsKeyId'
  | 'kmsEncryptionContext'
  | 'getEncryptionKeyForRun'
>;

/**
 * The encryption options, each explicit or else from its variable. A key
 * list is validated here, so `createWorld()` refuses to start on a
 * malformed one instead of failing every encrypted run it picks up. So are
 * KMS settings that would do nothing (no entry is wrapped by KMS): a
 * process configured for KMS but given a list without it most likely got
 * the wrong list.
 */
function encryptionSettings(
  env: Env,
  options: AwsWorldOptions,
  kmsKeyId: string | undefined,
  problems: string[]
): EncryptionSettings {
  let encryptionKeys = options.encryptionKeys;
  let keysSource = '`encryptionKeys`';
  if (encryptionKeys === undefined) {
    keysSource = ENCRYPTION_KEYS_ENV;
    const parsed = parseEncryptionKeysEnv(env[ENCRYPTION_KEYS_ENV]);
    if (parsed.problem) {
      problems.push(`${ENCRYPTION_KEYS_ENV} ${parsed.problem}`);
    }
    encryptionKeys = parsed.entries;
  }
  let keysValid = true;
  if (encryptionKeys !== undefined) {
    const found = encryptionKeyProblems(encryptionKeys);
    keysValid = found.length === 0;
    problems.push(...found.map((problem) => `${keysSource}: ${problem}`));
  }

  let kmsEncryptionContext: unknown = options.kmsEncryptionContext;
  let contextSource = '`kmsEncryptionContext`';
  if (kmsEncryptionContext === undefined) {
    contextSource = KMS_ENCRYPTION_CONTEXT_ENV;
    const raw = env[KMS_ENCRYPTION_CONTEXT_ENV]?.trim();
    if (raw) {
      try {
        kmsEncryptionContext = JSON.parse(raw);
      } catch {
        kmsEncryptionContext = raw;
      }
    }
  }
  if (
    kmsEncryptionContext !== undefined &&
    (typeof kmsEncryptionContext !== 'object' ||
      kmsEncryptionContext === null ||
      Array.isArray(kmsEncryptionContext) ||
      !Object.values(kmsEncryptionContext).every(
        (value) => typeof value === 'string'
      ))
  ) {
    problems.push(
      `${contextSource} must be a JSON object of string values, such as {"app":"my-app"}`
    );
    kmsEncryptionContext = undefined;
  }
  const context =
    kmsEncryptionContext &&
    Object.keys(kmsEncryptionContext as object).length > 0
      ? (kmsEncryptionContext as Record<string, string>)
      : undefined;

  const getEncryptionKeyForRun = options.getEncryptionKeyForRun;
  if (getEncryptionKeyForRun !== undefined) {
    if (typeof getEncryptionKeyForRun !== 'function') {
      problems.push('`getEncryptionKeyForRun` must be a function');
    } else if (encryptionKeys !== undefined) {
      problems.push(
        `pass either \`getEncryptionKeyForRun\` or encryption keys (\`encryptionKeys\` or ${ENCRYPTION_KEYS_ENV}), not both`
      );
    }
  }

  const kms =
    keysValid &&
    getEncryptionKeyForRun === undefined &&
    Array.isArray(encryptionKeys) &&
    usesKms(encryptionKeys);
  if (keysValid && !kms) {
    const noEffect = `has no effect: no entry of \`encryptionKeys\` or ${ENCRYPTION_KEYS_ENV} has a kmsCiphertext`;
    if (kmsKeyId !== undefined) {
      problems.push(`${ENV.kmsKeyId} (\`kmsKeyId\`) ${noEffect}`);
    }
    if (context !== undefined) {
      problems.push(`${contextSource} ${noEffect}`);
    }
  }

  return {
    ...(encryptionKeys !== undefined && { encryptionKeys }),
    ...(kmsKeyId !== undefined && { kmsKeyId }),
    ...(context !== undefined && { kmsEncryptionContext: context }),
    ...(getEncryptionKeyForRun !== undefined && { getEncryptionKeyForRun }),
  };
}

function checkUrl(value: string, name: string, problems: string[]): void {
  if (!value) return;
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    problems.push(`${name} "${value}" is not a valid URL`);
    return;
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    problems.push(`${name} "${value}" must use http or https`);
  }
}

/**
 * A numeric option: explicit, else its `WORKFLOW_AWS_*` variable, else the
 * default.
 */
function integerOption(
  env: Env,
  options: AwsWorldOptions,
  key: keyof typeof DEFAULTS,
  min: number,
  max: number,
  problems: string[]
): number {
  const raw = env[NUMBER_ENV[key]]?.trim();
  const fromEnv = options[key] === undefined && raw !== undefined && raw !== '';
  const value = options[key] ?? (fromEnv ? Number(raw) : DEFAULTS[key]);
  if (!Number.isInteger(value) || value < min || value > max) {
    const source = fromEnv ? NUMBER_ENV[key] : `\`${key}\``;
    problems.push(
      `${source} must be an integer between ${min} and ${max}, got ${fromEnv ? JSON.stringify(raw) : String(value)}`
    );
  }
  return value;
}
