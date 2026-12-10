/**
 * Encryption against the emulator's KMS: a key list whose root key is
 * wrapped by KMS, unwrapped with a real `Decrypt`, and end to end through
 * an app server of `@workflow/world-testing`, as world-postgres does in
 * `test/encryption.test.ts`: a run's payloads are stored encrypted, and a
 * separate World with the same variables decrypts them.
 */
import { hkdfSync } from 'node:crypto';
import {
  CreateKeyCommand,
  GenerateDataKeyCommand,
  GenerateDataKeyWithoutPlaintextCommand,
  KMSClient,
} from '@aws-sdk/client-kms';
import { importKey } from '@workflow/core/encryption';
import { hydrateWorkflowReturnValue } from '@workflow/core/serialization';
import { isEncryptedData } from '@workflow/core/serialization-format';
import {
  createFetcher,
  startServer,
} from '@workflow/world-testing/dist/src/util.mjs';
import { ulid } from 'ulid';
import { afterAll, beforeAll, describe, expect, inject, it, vi } from 'vitest';
import { createWorld } from '../../src/index.js';
import { useWorldTestingServers } from './world-testing-suite.js';

const aws = inject('aws');
const CONTEXT = { app: 'world-aws-integration' };

const kms = new KMSClient({ region: aws.region, endpoint: aws.endpoint });
let keyId: string;

beforeAll(async () => {
  const { KeyMetadata } = await kms.send(
    new CreateKeyCommand({ Description: 'world-aws encryption test' })
  );
  keyId = KeyMetadata?.KeyId ?? '';
  expect(keyId).not.toBe('');
});

afterAll(() => {
  kms.destroy();
});

const base64 = (bytes: Uint8Array | undefined) =>
  Buffer.from(bytes ?? []).toString('base64');
const hex = (key: Uint8Array | undefined) =>
  key && Buffer.from(key).toString('hex');

/** The root key wrapped by KMS, as `GenerateDataKeyWithoutPlaintext` makes it. */
async function wrappedRootKey(): Promise<string> {
  const { CiphertextBlob } = await kms.send(
    new GenerateDataKeyWithoutPlaintextCommand({
      KeyId: keyId,
      KeySpec: 'AES_256',
      EncryptionContext: CONTEXT,
    })
  );
  return base64(CiphertextBlob);
}

describe('a kmsCiphertext entry', () => {
  const resources = {
    region: aws.region,
    endpoint: aws.endpoint,
    tableName: aws.tableName,
    workflowQueueUrl: aws.workflowQueueUrl,
    stepQueueUrl: aws.stepQueueUrl,
  };

  it('resolves HKDF of the data key KMS generated, through a real Decrypt', async () => {
    const { CiphertextBlob, Plaintext } = await kms.send(
      new GenerateDataKeyCommand({
        KeyId: keyId,
        KeySpec: 'AES_256',
        EncryptionContext: CONTEXT,
      })
    );
    vi.stubEnv(
      'WORKFLOW_AWS_ENCRYPTION_KEYS',
      JSON.stringify([
        {
          id: 'k1',
          from: '2020-01-01T00:00:00Z',
          kmsCiphertext: base64(CiphertextBlob),
        },
      ])
    );
    vi.stubEnv('WORKFLOW_AWS_KMS_KEY_ID', keyId);
    vi.stubEnv('WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT', JSON.stringify(CONTEXT));
    const world = createWorld(resources);
    try {
      for (const runId of [`wrun_${ulid()}`, `wrun_${ulid()}`]) {
        const key = await world.getEncryptionKeyForRun?.(runId);
        expect(key).toHaveLength(32);
        const expected = hkdfSync(
          'sha256',
          Plaintext ?? new Uint8Array(),
          new Uint8Array(32),
          `workflow-world-aws|${runId}`,
          32
        );
        expect(hex(key)).toBe(Buffer.from(expected).toString('hex'));
      }
      const before = `wrun_${ulid(Date.parse('2019-12-31T00:00:00Z'))}`;
      expect(await world.getEncryptionKeyForRun?.(before)).toBeUndefined();
    } finally {
      await world.close();
      vi.unstubAllEnvs();
    }
  });

  it('fails, rather than store plaintext, when KMS refuses to decrypt', async () => {
    const world = createWorld({
      ...resources,
      encryptionKeys: [
        { id: 'k1', from: 0, kmsCiphertext: await wrappedRootKey() },
      ],
      // Not the context it was encrypted with.
      kmsEncryptionContext: { app: 'another-app' },
    });
    try {
      await expect(
        world.getEncryptionKeyForRun?.(`wrun_${ulid()}`)
      ).rejects.toThrow(/encryption key entry "k1" with AWS KMS/);
      await expect(world.start()).rejects.toThrow(/entry "k1"/);
    } finally {
      await world.close();
    }
  });
});

describe('end to end', () => {
  const world = useWorldTestingServers(9);

  async function runAddition(from: Date) {
    const env = {
      WORKFLOW_AWS_ENCRYPTION_KEYS: JSON.stringify([
        { id: 'k1', from, kmsCiphertext: await wrappedRootKey() },
      ]),
      WORKFLOW_AWS_KMS_KEY_ID: keyId,
      WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT: JSON.stringify(CONTEXT),
    };
    const server = await startServer({ world, env }).then(createFetcher);
    const { runId } = await server.invoke(
      'workflows/addition.ts',
      'addition',
      [1, 2]
    );
    const run = await vi.waitFor(
      async () => {
        const run = await server.getRun(runId);
        expect(run.status).toBe('completed');
        return run;
      },
      { interval: 200, timeout: 40_000 }
    );
    return { run, env };
  }

  it('encrypts runs created after the first entry', {
    timeout: 90_000,
  }, async () => {
    const { run, env } = await runAddition(new Date(Date.now() - 60_000));
    expect(isEncryptedData(run.input)).toBe(true);
    expect(isEncryptedData(run.output)).toBe(true);
    expect(run.encryptionPublicKey).toEqual(expect.any(String));

    // Another process with the same variables, and its own Decrypt.
    for (const [name, value] of Object.entries(env)) {
      vi.stubEnv(name, value);
    }
    const reader = createWorld();
    try {
      const raw = await reader.getEncryptionKeyForRun?.(run.runId);
      if (!raw) throw new Error('expected a key for an encrypted run');
      const output = await hydrateWorkflowReturnValue(
        run.output,
        run.runId,
        await importKey(raw)
      );
      expect(output).toEqual(3);
    } finally {
      await reader.close();
      vi.unstubAllEnvs();
    }
  });

  it('stores runs created before the first entry unencrypted', {
    timeout: 90_000,
  }, async () => {
    const { run } = await runAddition(
      new Date(Date.now() + 24 * 60 * 60 * 1000)
    );
    expect(isEncryptedData(run.input)).toBe(false);
    expect(isEncryptedData(run.output)).toBe(false);
    expect(run.encryptionPublicKey).toBeUndefined();
    expect(
      await hydrateWorkflowReturnValue(run.output, run.runId, undefined)
    ).toEqual(3);
  });
});
