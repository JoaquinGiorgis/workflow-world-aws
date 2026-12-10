/**
 * Encryption keys for the runtime's end-to-end encryption.
 *
 * The runtime encrypts run inputs, outputs, errors, hook payloads and
 * metadata, and stream chunks with AES-256-GCM before they reach the World,
 * whenever `getEncryptionKeyForRun()` returns a key for the run. The World
 * only provides the keys: each run's key is derived with HKDF from a root
 * key, picked from a list by the run's creation time, the same scheme as
 * world-postgres. A root key is given in the clear (`key`) or wrapped by AWS
 * KMS (`kmsCiphertext`), which is unwrapped once per process.
 */
import { hkdfSync } from 'node:crypto';
import { DecryptCommand, type KMSClient } from '@aws-sdk/client-kms';
import type { WorkflowRun } from '@workflow/world';
import { decodeTime } from 'ulid';

/**
 * One root key of an encryption key list, and the time from which it
 * applies. Exactly one of `key` and `kmsCiphertext`.
 */
export type AwsEncryptionKeyEntry = {
  /** Names the entry in error messages. Unique within the list. */
  id: string;
  /**
   * The first run creation time this entry applies to: an ISO 8601 string
   * with `Z` or a UTC offset (or a bare `YYYY-MM-DD` date, read as UTC), a
   * `Date`, or epoch milliseconds.
   */
  from: string | Date | number;
} & (
  | {
      /**
       * A 32-byte root key, as a base64 string or raw bytes, or `null` for
       * "no key": runs created from `from` until the next entry are stored
       * unencrypted.
       */
      key: string | Uint8Array | null;
      kmsCiphertext?: undefined;
    }
  | {
      /**
       * The 32-byte root key encrypted by AWS KMS: the `CiphertextBlob` of
       * `aws kms generate-data-key-without-plaintext --key-spec AES_256`, as
       * base64 or raw bytes. Decrypted with KMS once per process.
       */
      kmsCiphertext: string | Uint8Array;
      key?: undefined;
    }
);

/**
 * Resolves a run's 32-byte encryption key from its ID, or `undefined` to
 * store the run unencrypted. `context` carries the run's `deploymentId` when
 * the caller knows it.
 */
export type GetEncryptionKeyForRun = (
  runId: string,
  context?: { deploymentId?: string } & Record<string, unknown>
) => Promise<Uint8Array | undefined>;

/** How a key list reaches AWS KMS. */
export interface KmsUnwrapOptions {
  kms: KMSClient;
  /** Passed as `KeyId` to `Decrypt`, so only that key's blobs are accepted. */
  keyId?: string;
  /** Passed as `EncryptionContext` to `Decrypt`. */
  encryptionContext?: Record<string, string>;
}

type ResolvedEntry = { id: string; from: number } & (
  | { root: Buffer | null; ciphertext?: undefined }
  | { root?: undefined; ciphertext: Buffer }
);

const ROOT_KEY_BYTES = 32;
const BASE64 = /^[A-Za-z0-9+/]+={0,2}$/;
const RUN_ID_PREFIX = 'wrun_';
const ULID = /^[0-9A-HJKMNP-TV-Z]{26}$/i;
/**
 * ISO 8601 times that mean the same instant in every process: a date-time
 * with `Z` or an offset, or a bare date, which `Date.parse` reads as UTC. A
 * date-time without either is read in the process's local timezone, so the
 * same key list would map a run to different entries on different hosts.
 */
const ABSOLUTE_TIME =
  /^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))?$/i;

/**
 * The HKDF `info` label for a run's key. Part of every stored ciphertext's
 * key, so changing it makes existing encrypted runs unreadable.
 */
const runKeyInfo = (runId: string) => `workflow-world-aws|${runId}`;

const HKDF_SALT = new Uint8Array(32);

const describe = (id: string) => `entry ${JSON.stringify(id)}`;

function parseBytes(
  id: string,
  field: 'key' | 'kmsCiphertext',
  value: string | Uint8Array,
  problems: string[]
): Buffer | undefined {
  if (typeof value === 'string') {
    if (!BASE64.test(value)) {
      problems.push(`${describe(id)}: ${field} is not base64`);
      return undefined;
    }
    return Buffer.from(value, 'base64');
  }
  if (value instanceof Uint8Array) return Buffer.from(value);
  problems.push(
    `${describe(id)}: ${field} must be a base64 string or bytes${field === 'key' ? ', or null' : ''}`
  );
  return undefined;
}

function parseFrom(
  id: string,
  from: AwsEncryptionKeyEntry['from'],
  problems: string[]
): number | undefined {
  if (typeof from === 'string' && !ABSOLUTE_TIME.test(from)) {
    problems.push(
      `${describe(id)}: from must be an ISO 8601 time with Z or a UTC offset, such as 2027-01-15T00:00:00Z`
    );
    return undefined;
  }
  const time =
    from instanceof Date
      ? from.getTime()
      : typeof from === 'number'
        ? from
        : typeof from === 'string'
          ? Date.parse(from)
          : Number.NaN;
  if (!Number.isFinite(time)) {
    problems.push(`${describe(id)}: from is not a valid time`);
    return undefined;
  }
  return time;
}

/**
 * Validates a key list and sorts it newest first. A malformed entry, a
 * duplicate `id` or a duplicate `from` is a problem, so a World configured
 * with a bad list refuses to start instead of picking a key nobody intended.
 */
function resolveEntries(entries: unknown): {
  resolved: ResolvedEntry[];
  problems: string[];
} {
  const problems: string[] = [];
  if (!Array.isArray(entries)) {
    problems.push('expected an array of { id, from, key or kmsCiphertext }');
    return { resolved: [], problems };
  }
  const ids = new Set<string>();
  const froms = new Set<number>();
  const resolved: ResolvedEntry[] = [];
  for (const entry of entries as Partial<AwsEncryptionKeyEntry>[]) {
    const id = entry?.id;
    if (typeof id !== 'string' || id === '') {
      problems.push('every entry needs a non-empty string id');
      continue;
    }
    if (ids.has(id)) {
      problems.push(`duplicate id ${JSON.stringify(id)}`);
      continue;
    }
    ids.add(id);
    const from = parseFrom(
      id,
      entry.from as AwsEncryptionKeyEntry['from'],
      problems
    );
    if (from !== undefined) {
      if (froms.has(from)) {
        problems.push(`${describe(id)}: another entry has the same from`);
      }
      froms.add(from);
    }
    const hasKey = entry.key !== undefined;
    const hasCiphertext = entry.kmsCiphertext !== undefined;
    if (hasKey === hasCiphertext) {
      problems.push(
        `${describe(id)}: needs exactly one of key (a root key, or null) and kmsCiphertext`
      );
      continue;
    }
    if (hasCiphertext) {
      const ciphertext = parseBytes(
        id,
        'kmsCiphertext',
        entry.kmsCiphertext as string | Uint8Array,
        problems
      );
      if (ciphertext?.byteLength === 0) {
        problems.push(`${describe(id)}: kmsCiphertext is empty`);
      } else if (ciphertext && from !== undefined) {
        resolved.push({ id, from, ciphertext });
      }
      continue;
    }
    if (entry.key === null) {
      if (from !== undefined) resolved.push({ id, from, root: null });
      continue;
    }
    const root = parseBytes(
      id,
      'key',
      entry.key as string | Uint8Array,
      problems
    );
    if (root && root.byteLength !== ROOT_KEY_BYTES) {
      problems.push(
        `${describe(id)}: key must be ${ROOT_KEY_BYTES} bytes, or null`
      );
    } else if (root && from !== undefined) {
      resolved.push({ id, from, root });
    }
  }
  return { resolved: resolved.sort((a, b) => b.from - a.from), problems };
}

/** The problems of a key list, empty when it is valid. */
export function encryptionKeyProblems(entries: unknown): string[] {
  return resolveEntries(entries).problems;
}

/** Whether any entry of a (valid) key list is wrapped by KMS. */
export function usesKms(entries: readonly AwsEncryptionKeyEntry[]): boolean {
  return entries.some((entry) => entry.kmsCiphertext !== undefined);
}

/**
 * Parses the JSON key list of WORKFLOW_AWS_ENCRYPTION_KEYS: the entries,
 * `undefined` when the variable is unset or blank, or the problem.
 */
export function parseEncryptionKeysEnv(value: string | undefined): {
  entries?: AwsEncryptionKeyEntry[];
  problem?: string;
} {
  if (value === undefined || value.trim() === '') return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    return { problem: 'is not valid JSON' };
  }
  if (!Array.isArray(parsed)) {
    return {
      problem: 'must be a JSON array of { id, from, key or kmsCiphertext }',
    };
  }
  return { entries: parsed as AwsEncryptionKeyEntry[] };
}

/** A key function for a key list, and a way to wait for its KMS unwraps. */
export interface KeyListResolver {
  resolve: GetEncryptionKeyForRun;
  /**
   * Unwraps every `kmsCiphertext` entry that is not unwrapped yet, and
   * rejects if one fails. Shares the unwraps already in flight.
   */
  unwrapAll(): Promise<void>;
}

/**
 * A key function for a root key list. Each run uses the newest entry whose
 * `from` is at or before the run's creation time, read from the ULID in its
 * ID, so every process maps a run to the same entry without I/O. The run's
 * key is HKDF-SHA256 of that entry's root key, with 32 zero bytes as salt
 * and `workflow-world-aws|<runId>` as info. Runs created before the oldest
 * entry, or under a `null` key, are stored unencrypted.
 *
 * A `kmsCiphertext` entry is decrypted with KMS the first time it is needed
 * and kept in memory for the life of the process. Concurrent callers share
 * the one `Decrypt`; a failed one is forgotten, so the next caller tries
 * again, and fails the operation that needed the key: a run under that entry
 * is never stored unencrypted instead.
 *
 * @throws {Error} on a malformed list (validate it with
 *   {@link encryptionKeyProblems} first to collect every problem).
 */
export function createKeyListResolver(
  entries: readonly AwsEncryptionKeyEntry[],
  kms?: KmsUnwrapOptions
): KeyListResolver {
  const { resolved, problems } = resolveEntries(entries);
  if (problems.length > 0) {
    throw new Error(`Invalid encryption keys: ${problems.join('; ')}`);
  }
  if (!kms && resolved.some((entry) => entry.ciphertext)) {
    throw new Error('Encryption keys with kmsCiphertext need a KMS client');
  }

  const unwrapped = new Map<ResolvedEntry, Promise<Buffer>>();
  const rootOf = (entry: ResolvedEntry): Promise<Buffer | null> => {
    if (!entry.ciphertext) return Promise.resolve(entry.root);
    let pending = unwrapped.get(entry);
    if (!pending) {
      const unwrapping = unwrap(
        entry.id,
        entry.ciphertext,
        kms as KmsUnwrapOptions
      );
      unwrapped.set(entry, unwrapping);
      // Also marks the rejection handled when nobody awaits it yet (the
      // unwrap createWorld() starts in the background).
      unwrapping.catch(() => {
        if (unwrapped.get(entry) === unwrapping) unwrapped.delete(entry);
      });
      pending = unwrapping;
    }
    return pending;
  };

  return {
    async resolve(runId) {
      if (!runId.startsWith(RUN_ID_PREFIX)) return undefined;
      // An ID without a ULID time can't have been encrypted by this
      // resolver either, so treating it as unencrypted keeps reads
      // consistent.
      const createdAt = ulidTime(runId.slice(RUN_ID_PREFIX.length));
      if (createdAt === undefined) return undefined;
      const entry = resolved.find((candidate) => candidate.from <= createdAt);
      if (!entry) return undefined;
      const root = await rootOf(entry);
      if (!root) return undefined;
      // A new array per call: callers may mutate the key they get.
      return new Uint8Array(
        hkdfSync('sha256', root, HKDF_SALT, runKeyInfo(runId), ROOT_KEY_BYTES)
      );
    },
    async unwrapAll() {
      await Promise.all(
        resolved.filter((entry) => entry.ciphertext).map(rootOf)
      );
    },
  };
}

/** The time of a ULID, or `undefined` when it is not one. */
function ulidTime(body: string): number | undefined {
  if (!ULID.test(body)) return undefined;
  try {
    return decodeTime(body);
  } catch {
    return undefined;
  }
}

/**
 * Decrypts an entry's root key with KMS. The error names the entry and the
 * KMS error, never key material.
 */
async function unwrap(
  id: string,
  ciphertext: Buffer,
  options: KmsUnwrapOptions
): Promise<Buffer> {
  let plaintext: Uint8Array | undefined;
  try {
    ({ Plaintext: plaintext } = await options.kms.send(
      new DecryptCommand({
        CiphertextBlob: ciphertext,
        ...(options.keyId !== undefined && { KeyId: options.keyId }),
        ...(options.encryptionContext !== undefined && {
          EncryptionContext: options.encryptionContext,
        }),
      })
    ));
  } catch (error) {
    const { name, message } = (error ?? {}) as {
      name?: unknown;
      message?: unknown;
    };
    throw new Error(
      `Could not decrypt the kmsCiphertext of encryption key ${describe(id)} with AWS KMS (${String(name ?? 'Error')}): ${String(message ?? error)}`,
      { cause: error }
    );
  }
  const length = plaintext?.byteLength ?? 0;
  if (!plaintext || length !== ROOT_KEY_BYTES) {
    plaintext?.fill(0);
    throw new Error(
      `AWS KMS decrypted the kmsCiphertext of encryption key ${describe(id)} to ${length} bytes, not ${ROOT_KEY_BYTES}: generate it with --key-spec AES_256`
    );
  }
  const root = Buffer.from(plaintext);
  plaintext.fill(0);
  return root;
}

/**
 * The World's `getEncryptionKeyForRun()`, which the runtime calls either
 * with a run or with a run ID and a context. Both shapes reach `resolve` as
 * a run ID and the run's `deploymentId`, so they return the same key.
 */
export function toWorldKeyFunction(resolve: GetEncryptionKeyForRun) {
  function getEncryptionKeyForRun(
    run: WorkflowRun
  ): Promise<Uint8Array | undefined>;
  function getEncryptionKeyForRun(
    runId: string,
    context?: Record<string, unknown>
  ): Promise<Uint8Array | undefined>;
  function getEncryptionKeyForRun(
    run: WorkflowRun | string,
    context?: Record<string, unknown>
  ) {
    return typeof run === 'string'
      ? resolve(run, context)
      : resolve(run.runId, { deploymentId: run.deploymentId });
  }
  return getEncryptionKeyForRun;
}
