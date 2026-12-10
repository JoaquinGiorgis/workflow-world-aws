import { hkdfSync, randomBytes } from 'node:crypto';
import { DecryptCommand, KMSClient } from '@aws-sdk/client-kms';
import { mockClient } from 'aws-sdk-client-mock';
import { ulid } from 'ulid';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  type AwsEncryptionKeyEntry,
  createKeyListResolver,
  encryptionKeyProblems,
  parseEncryptionKeysEnv,
  toWorldKeyFunction,
} from './encryption.js';
import {
  AwsWorldConfigError,
  createClients,
  createWorld,
  destroyClients,
  resolveConfig,
} from './index.js';

const DAY = 24 * 60 * 60 * 1000;
const T0 = Date.parse('2027-01-15T00:00:00Z');
const runIdAt = (time: number) => `wrun_${ulid(time)}`;
const rootKey = () => randomBytes(32).toString('base64');
const hex = (key: Uint8Array | undefined) =>
  key && Buffer.from(key).toString('hex');

/**
 * HKDF-SHA256 of the bytes 0..31, salt 32 zero bytes, info
 * `workflow-world-aws|wrun_01KF0000000000000000000000`, computed once with
 * node:crypto outside the World.
 */
const KNOWN_ANSWER =
  '0621cedeec3e5a45f063d302f57aadc3175dbbe39b72c723902b3e8fcd0be850';

const options = {
  region: 'us-east-1',
  tableName: 'workflow',
  workflowQueueUrl: 'http://localhost:4566/000000000000/workflow',
  stepQueueUrl: 'http://localhost:4566/000000000000/step',
  endpoint: 'http://localhost:4566',
};

const kmsError = (name: string, message: string) =>
  Object.assign(new Error(message), { name });

afterEach(() => {
  vi.unstubAllEnvs();
});

describe('createKeyListResolver', () => {
  const k1 = rootKey();
  const k2 = rootKey();
  const entries: AwsEncryptionKeyEntry[] = [
    { id: 'k2', from: new Date(T0 + 30 * DAY).toISOString(), key: k2 },
    { id: 'k1', from: new Date(T0).toISOString(), key: k1 },
  ];
  const { resolve } = createKeyListResolver(entries);

  it('stores runs created before the oldest entry unencrypted', async () => {
    expect(await resolve(runIdAt(T0 - 1))).toBeUndefined();
  });

  it('uses the newest entry whose from is at or before the run creation time', async () => {
    const onlyK1 = createKeyListResolver([{ id: 'k1', from: T0, key: k1 }]);
    const onlyK2 = createKeyListResolver([{ id: 'k2', from: T0, key: k2 }]);
    const early = runIdAt(T0);
    const late = runIdAt(T0 + 30 * DAY);
    expect(hex(await resolve(early))).toBe(hex(await onlyK1.resolve(early)));
    expect(hex(await resolve(late))).toBe(hex(await onlyK2.resolve(late)));
    expect(hex(await resolve(late))).not.toBe(hex(await onlyK1.resolve(late)));
  });

  it('derives a distinct 32-byte key per run and per root key, the same in every process', async () => {
    const a = runIdAt(T0 + DAY);
    const b = runIdAt(T0 + DAY);
    const keyA = await resolve(a);
    expect(keyA).toHaveLength(32);
    expect(hex(keyA)).not.toBe(hex(await resolve(b)));
    // Another process builds its own resolver from the same list.
    expect(hex(await createKeyListResolver(entries).resolve(a))).toBe(
      hex(keyA)
    );
    const other = createKeyListResolver([{ id: 'k1', from: T0, key: k2 }]);
    expect(hex(await other.resolve(a))).not.toBe(hex(keyA));
  });

  // The derivation is a compatibility contract: every stored ciphertext's
  // key depends on it, so a change makes existing runs unreadable.
  it('matches HKDF-SHA256(root, zero salt, "workflow-world-aws|<runId>")', async () => {
    const root = Buffer.from(Array.from({ length: 32 }, (_, i) => i));
    const runId = 'wrun_01KF0000000000000000000000';
    const expected = hkdfSync(
      'sha256',
      root,
      new Uint8Array(32),
      `workflow-world-aws|${runId}`,
      32
    );
    const key = await createKeyListResolver([
      { id: 'k', from: 0, key: root.toString('base64') },
    ]).resolve(runId);
    expect(hex(key)).toBe(Buffer.from(expected).toString('hex'));
    expect(hex(key)).toBe(KNOWN_ANSWER);
  });

  it('stores runs under a null entry unencrypted and keeps older entries', async () => {
    const withOff = createKeyListResolver([
      { id: 'off', from: T0 + 10 * DAY, key: null },
      { id: 'k1', from: T0, key: k1 },
    ]);
    expect(await withOff.resolve(runIdAt(T0 + 10 * DAY))).toBeUndefined();
    const older = runIdAt(T0 + DAY);
    expect(hex(await withOff.resolve(older))).toBe(hex(await resolve(older)));
  });

  it('accepts from as a Date or epoch milliseconds, and raw key bytes', async () => {
    const runId = runIdAt(T0 + DAY);
    const bytes = createKeyListResolver([
      { id: 'k1', from: new Date(T0), key: Buffer.from(k1, 'base64') },
    ]);
    const millis = createKeyListResolver([{ id: 'k1', from: T0, key: k1 }]);
    expect(hex(await bytes.resolve(runId))).toBe(hex(await resolve(runId)));
    expect(hex(await millis.resolve(runId))).toBe(hex(await resolve(runId)));
  });

  it('reads an ISO from with an offset, or a bare date, as an absolute time', async () => {
    const runId = runIdAt(T0);
    const utc = createKeyListResolver([{ id: 'k1', from: T0, key: k1 }]);
    for (const from of [
      '2027-01-15',
      '2027-01-15T00:00:00Z',
      '2027-01-15T01:00:00+01:00',
    ]) {
      const resolver = createKeyListResolver([{ id: 'k1', from, key: k1 }]);
      expect(hex(await resolver.resolve(runId))).toBe(
        hex(await utc.resolve(runId))
      );
      expect(await resolver.resolve(runIdAt(T0 - 1))).toBeUndefined();
    }
  });

  it('stores IDs without a ULID time unencrypted', async () => {
    expect(await resolve('wrun_test')).toBeUndefined();
    expect(await resolve('wrun_01KF00000000000000000000!!')).toBeUndefined();
    expect(await resolve('not-a-run-id')).toBeUndefined();
    expect(await resolve(ulid(T0 + DAY))).toBeUndefined();
  });

  it('returns a new array on every call', async () => {
    const runId = runIdAt(T0 + DAY);
    const first = await resolve(runId);
    const expected = hex(first);
    first?.fill(0);
    expect(hex(await resolve(runId))).toBe(expected);
  });

  it.each([
    ['a key that is not base64', [{ id: 'k', from: T0, key: 'not base64!' }]],
    [
      'a key that is not 32 bytes',
      [{ id: 'k', from: T0, key: randomBytes(16).toString('base64') }],
    ],
    ['an invalid from', [{ id: 'k', from: 'soon', key: rootKey() }]],
    // Read in each process's local timezone, so hosts would disagree.
    [
      'a from without a timezone',
      [{ id: 'k', from: '2027-01-15T00:00:00', key: rootKey() }],
    ],
    [
      'a from in a non-ISO format',
      [{ id: 'k', from: 'Jan 15 2027', key: rootKey() }],
    ],
    ['a missing id', [{ from: T0, key: rootKey() }]],
    ['an empty id', [{ id: '', from: T0, key: rootKey() }]],
    [
      'a duplicate id',
      [
        { id: 'k', from: T0, key: rootKey() },
        { id: 'k', from: T0 + DAY, key: rootKey() },
      ],
    ],
    [
      'a duplicate from',
      [
        { id: 'a', from: T0, key: rootKey() },
        { id: 'b', from: new Date(T0).toISOString(), key: rootKey() },
      ],
    ],
    ['neither key nor kmsCiphertext', [{ id: 'k', from: T0 }]],
    [
      'both key and kmsCiphertext',
      [{ id: 'k', from: T0, key: rootKey(), kmsCiphertext: rootKey() }],
    ],
    [
      'a kmsCiphertext that is not base64',
      [{ id: 'k', from: T0, kmsCiphertext: 'not base64!' }],
    ],
    ['not an array', { id: 'k', from: T0, key: rootKey() }],
  ])('rejects %s', (_, list) => {
    expect(encryptionKeyProblems(list)).not.toEqual([]);
    expect(() =>
      createKeyListResolver(list as unknown as AwsEncryptionKeyEntry[])
    ).toThrow(/Invalid encryption keys/);
  });
});

describe('kmsCiphertext entries', () => {
  const plaintext = randomBytes(32);
  const ciphertext = randomBytes(184);
  const kmsEntry: AwsEncryptionKeyEntry = {
    id: 'kms-1',
    from: T0,
    kmsCiphertext: ciphertext.toString('base64'),
  };
  const plainEquivalent = createKeyListResolver([
    { id: 'plain', from: T0, key: plaintext },
  ]);

  function setUp(
    extra: { keyId?: string; encryptionContext?: Record<string, string> } = {}
  ) {
    const client = new KMSClient({ region: 'us-east-1' });
    const kms = mockClient(client);
    const resolver = createKeyListResolver([kmsEntry], {
      kms: client,
      ...extra,
    });
    return { kms, resolver };
  }

  it('decrypts once for many concurrent and sequential runs', async () => {
    const { kms, resolver } = setUp();
    kms.on(DecryptCommand).callsFake(async () => {
      await new Promise((done) => setTimeout(done, 10));
      return { Plaintext: new Uint8Array(plaintext) };
    });
    const runs = Array.from({ length: 20 }, (_, i) => runIdAt(T0 + i));
    const keys = await Promise.all(
      runs.map((runId) => resolver.resolve(runId))
    );
    for (const [i, runId] of runs.entries()) {
      expect(hex(keys[i])).toBe(hex(await plainEquivalent.resolve(runId)));
    }
    await resolver.resolve(runIdAt(T0 + DAY));
    await resolver.unwrapAll();
    expect(kms.commandCalls(DecryptCommand)).toHaveLength(1);
    const input = kms.commandCalls(DecryptCommand)[0]?.args[0].input;
    expect(Buffer.from(input?.CiphertextBlob ?? []).equals(ciphertext)).toBe(
      true
    );
    expect(input).not.toHaveProperty('KeyId');
    expect(input).not.toHaveProperty('EncryptionContext');
  });

  it('passes KeyId and EncryptionContext when configured', async () => {
    const { kms, resolver } = setUp({
      keyId: 'alias/workflow',
      encryptionContext: { app: 'my-app' },
    });
    kms.on(DecryptCommand).resolves({ Plaintext: new Uint8Array(plaintext) });
    await resolver.resolve(runIdAt(T0));
    expect(kms.commandCalls(DecryptCommand)[0]?.args[0].input).toMatchObject({
      KeyId: 'alias/workflow',
      EncryptionContext: { app: 'my-app' },
    });
  });

  it('does not call KMS for runs no KMS entry covers', async () => {
    const { kms, resolver } = setUp();
    expect(await resolver.resolve(runIdAt(T0 - 1))).toBeUndefined();
    expect(kms.commandCalls(DecryptCommand)).toHaveLength(0);
  });

  it('fails the operation with the entry and the KMS error, and retries on the next call', async () => {
    const { kms, resolver } = setUp();
    kms
      .on(DecryptCommand)
      .rejectsOnce(
        kmsError(
          'AccessDeniedException',
          'User is not authorized to perform: kms:Decrypt'
        )
      )
      .resolves({ Plaintext: new Uint8Array(plaintext) });
    const runId = runIdAt(T0);
    const error = await resolver.resolve(runId).catch((caught) => caught);
    expect(String(error)).toMatch(
      /encryption key entry "kms-1" with AWS KMS \(AccessDeniedException\)/
    );
    expect(String(error)).not.toContain(plaintext.toString('base64'));
    expect(hex(await resolver.resolve(runId))).toBe(
      hex(await plainEquivalent.resolve(runId))
    );
    expect(kms.commandCalls(DecryptCommand)).toHaveLength(2);
  });

  it('rejects a plaintext that is not 32 bytes', async () => {
    const { kms, resolver } = setUp();
    kms.on(DecryptCommand).resolves({ Plaintext: randomBytes(16) });
    await expect(resolver.resolve(runIdAt(T0))).rejects.toThrow(
      /entry "kms-1" to 16 bytes, not 32/
    );
    await expect(resolver.unwrapAll()).rejects.toThrow(/16 bytes/);
  });

  it('accepts a kmsCiphertext as raw bytes', async () => {
    const client = new KMSClient({ region: 'us-east-1' });
    const kms = mockClient(client);
    kms.on(DecryptCommand).resolves({ Plaintext: new Uint8Array(plaintext) });
    const resolver = createKeyListResolver(
      [
        {
          id: 'kms-bytes',
          from: T0,
          kmsCiphertext: new Uint8Array(ciphertext),
        },
      ],
      { kms: client }
    );
    const runId = runIdAt(T0);
    expect(hex(await resolver.resolve(runId))).toBe(
      hex(await plainEquivalent.resolve(runId))
    );
    const sent = kms.commandCalls(DecryptCommand)[0]?.args[0].input;
    expect(Buffer.from(sent?.CiphertextBlob ?? []).equals(ciphertext)).toBe(
      true
    );
  });

  it('does not unwrap a KMS entry hidden under a later null entry', async () => {
    const client = new KMSClient({ region: 'us-east-1' });
    const kms = mockClient(client);
    kms.on(DecryptCommand).resolves({ Plaintext: new Uint8Array(plaintext) });
    const resolver = createKeyListResolver(
      [{ id: 'off', from: T0 + 30 * DAY, key: null }, kmsEntry],
      { kms: client }
    );
    expect(await resolver.resolve(runIdAt(T0 + 31 * DAY))).toBeUndefined();
    expect(kms.commandCalls(DecryptCommand)).toHaveLength(0);
    const runId = runIdAt(T0 + DAY);
    expect(hex(await resolver.resolve(runId))).toBe(
      hex(await plainEquivalent.resolve(runId))
    );
    expect(kms.commandCalls(DecryptCommand)).toHaveLength(1);
  });

  it('needs a KMS client', () => {
    expect(() => createKeyListResolver([kmsEntry])).toThrow(/KMS client/);
  });
});

describe('parseEncryptionKeysEnv', () => {
  it('treats an unset or blank variable as no keys', () => {
    expect(parseEncryptionKeysEnv(undefined)).toEqual({});
    expect(parseEncryptionKeysEnv('  ')).toEqual({});
  });

  it('rejects invalid JSON and non-array values', () => {
    expect(parseEncryptionKeysEnv('[{').problem).toMatch(/not valid JSON/);
    expect(parseEncryptionKeysEnv('{"id":"k"}').problem).toMatch(/JSON array/);
  });
});

describe('toWorldKeyFunction', () => {
  it('passes both call shapes to the resolver as a run ID and deploymentId', async () => {
    const resolve = vi.fn(async () => new Uint8Array(32));
    const getKey = toWorldKeyFunction(resolve);
    await getKey('wrun_a', { deploymentId: 'v1' });
    await getKey({ runId: 'wrun_b', deploymentId: 'v2' } as never);
    expect(resolve.mock.calls).toEqual([
      ['wrun_a', { deploymentId: 'v1' }],
      ['wrun_b', { deploymentId: 'v2' }],
    ]);
  });

  it('gives the same key for a run and for its ID', async () => {
    const getKey = toWorldKeyFunction(
      createKeyListResolver([{ id: 'k', from: T0, key: rootKey() }]).resolve
    );
    const runId = runIdAt(T0 + DAY);
    expect(hex(await getKey({ runId, deploymentId: 'aws' } as never))).toBe(
      hex(await getKey(runId))
    );
  });
});

describe('encryption configuration', () => {
  const problemsOf = (fn: () => unknown): readonly string[] => {
    try {
      fn();
    } catch (error) {
      expect(error).toBeInstanceOf(AwsWorldConfigError);
      return (error as AwsWorldConfigError).problems;
    }
    throw new Error('expected an AwsWorldConfigError');
  };
  const keyList = () => [{ id: 'k1', from: T0, key: rootKey() }];

  it('has no getEncryptionKeyForRun without keys or a callback', async () => {
    const world = createWorld(options);
    expect(world).not.toHaveProperty('getEncryptionKeyForRun');
    await world.close();
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', ' ');
    const blank = createWorld(options);
    expect(blank).not.toHaveProperty('getEncryptionKeyForRun');
    await blank.close();
    const empty = createWorld({ ...options, encryptionKeys: [] });
    expect(empty).not.toHaveProperty('getEncryptionKeyForRun');
    await empty.close();
  });

  it('reads WORKFLOW_AWS_ENCRYPTION_KEYS', async () => {
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', JSON.stringify(keyList()));
    const world = createWorld(options);
    expect(await world.getEncryptionKeyForRun?.(runIdAt(T0))).toHaveLength(32);
    expect(
      await world.getEncryptionKeyForRun?.(runIdAt(T0 - 1))
    ).toBeUndefined();
    await world.close();
  });

  it('prefers the encryptionKeys option over the variable', async () => {
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', '[{');
    const world = createWorld({ ...options, encryptionKeys: keyList() });
    expect(await world.getEncryptionKeyForRun?.(runIdAt(T0))).toHaveLength(32);
    await world.close();
  });

  it('uses a getEncryptionKeyForRun callback', async () => {
    const key = new Uint8Array(32).fill(7);
    const world = createWorld({
      ...options,
      getEncryptionKeyForRun: async () => key,
    });
    expect(await world.getEncryptionKeyForRun?.('wrun_x')).toBe(key);
    await world.close();
  });

  it('refuses to start with a malformed key list, listing every problem', () => {
    vi.stubEnv(
      'WORKFLOW_AWS_ENCRYPTION_KEYS',
      JSON.stringify([
        { id: 'k1' },
        { id: 'k2', from: '2027-01-15T00:00:00', key: rootKey() },
      ])
    );
    expect(problemsOf(() => createWorld(options))).toEqual([
      'WORKFLOW_AWS_ENCRYPTION_KEYS: entry "k1": from is not a valid time',
      'WORKFLOW_AWS_ENCRYPTION_KEYS: entry "k1": needs exactly one of key (a root key, or null) and kmsCiphertext',
      'WORKFLOW_AWS_ENCRYPTION_KEYS: entry "k2": from must be an ISO 8601 time with Z or a UTC offset, such as 2027-01-15T00:00:00Z',
    ]);
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', '{"id":"k1"}');
    expect(problemsOf(() => createWorld(options))).toEqual([
      'WORKFLOW_AWS_ENCRYPTION_KEYS must be a JSON array of { id, from, key or kmsCiphertext }',
    ]);
  });

  it('refuses a callback together with an empty key list', () => {
    expect(
      problemsOf(() =>
        createWorld({
          ...options,
          encryptionKeys: [],
          getEncryptionKeyForRun: async () => undefined,
        })
      )
    ).toEqual([
      'pass either `getEncryptionKeyForRun` or encryption keys (`encryptionKeys` or WORKFLOW_AWS_ENCRYPTION_KEYS), not both',
    ]);
  });

  it('refuses a callback together with a key list', () => {
    const callback = async () => undefined;
    expect(
      problemsOf(() =>
        createWorld({
          ...options,
          encryptionKeys: keyList(),
          getEncryptionKeyForRun: callback,
        })
      )
    ).toEqual([
      'pass either `getEncryptionKeyForRun` or encryption keys (`encryptionKeys` or WORKFLOW_AWS_ENCRYPTION_KEYS), not both',
    ]);
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', JSON.stringify(keyList()));
    expect(() =>
      createWorld({ ...options, getEncryptionKeyForRun: callback })
    ).toThrow(/not both/);
  });

  it('refuses KMS settings without a kmsCiphertext entry', () => {
    vi.stubEnv('WORKFLOW_AWS_KMS_KEY_ID', 'alias/workflow');
    vi.stubEnv('WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT', '{"app":"my-app"}');
    expect(
      problemsOf(() =>
        resolveConfig(process.env, { ...options, encryptionKeys: keyList() })
      )
    ).toEqual([
      'WORKFLOW_AWS_KMS_KEY_ID (`kmsKeyId`) has no effect: no entry of `encryptionKeys` or WORKFLOW_AWS_ENCRYPTION_KEYS has a kmsCiphertext',
      'WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT has no effect: no entry of `encryptionKeys` or WORKFLOW_AWS_ENCRYPTION_KEYS has a kmsCiphertext',
    ]);
  });

  it.each([
    ['not JSON', 'app=my-app'],
    ['an array', '["my-app"]'],
    ['a value that is not a string', '{"version":2}'],
  ])('rejects a WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT that is %s', (_, value) => {
    vi.stubEnv('WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT', value);
    expect(problemsOf(() => resolveConfig(process.env, options))).toEqual([
      'WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT must be a JSON object of string values, such as {"app":"my-app"}',
    ]);
  });

  it('reads the KMS settings from their variables', () => {
    vi.stubEnv('WORKFLOW_AWS_KMS_KEY_ID', ' alias/workflow ');
    vi.stubEnv('WORKFLOW_AWS_KMS_ENCRYPTION_CONTEXT', '{"app":"my-app"}');
    const entries = [{ id: 'k', from: T0, kmsCiphertext: rootKey() }];
    vi.stubEnv('WORKFLOW_AWS_ENCRYPTION_KEYS', JSON.stringify(entries));
    expect(resolveConfig(process.env, options)).toMatchObject({
      encryptionKeys: entries,
      kmsKeyId: 'alias/workflow',
      kmsEncryptionContext: { app: 'my-app' },
    });
  });

  describe('with a kmsCiphertext entry', () => {
    const plaintext = randomBytes(32);
    const entries = [{ id: 'kms-1', from: T0, kmsCiphertext: rootKey() }];

    function setUp(kmsGiven: boolean, decrypt?: Error) {
      const clients = createClients(options);
      const kmsClient = new KMSClient({ region: 'us-east-1' });
      const kms = mockClient(kmsGiven ? kmsClient : KMSClient);
      if (decrypt) kms.on(DecryptCommand).rejects(decrypt);
      else {
        kms
          .on(DecryptCommand)
          .resolves({ Plaintext: new Uint8Array(plaintext) });
      }
      const world = createWorld({
        ...options,
        clients: kmsGiven ? { ...clients, kms: kmsClient } : clients,
        encryptionKeys: entries,
        kmsKeyId: 'alias/workflow',
        kmsEncryptionContext: { app: 'my-app' },
      });
      const done = async () => {
        await world.close();
        kms.restore();
        destroyClients(clients);
        kmsClient.destroy();
      };
      return { world, kms, done };
    }

    it('starts unwrapping when the World is created, once', async () => {
      const { world, kms, done } = setUp(true);
      try {
        await vi.waitFor(() =>
          expect(kms.commandCalls(DecryptCommand)).toHaveLength(1)
        );
        expect(
          kms.commandCalls(DecryptCommand)[0]?.args[0].input
        ).toMatchObject({
          KeyId: 'alias/workflow',
          EncryptionContext: { app: 'my-app' },
        });
        const runId = runIdAt(T0 + DAY);
        const expected = hkdfSync(
          'sha256',
          plaintext,
          new Uint8Array(32),
          `workflow-world-aws|${runId}`,
          32
        );
        expect(hex(await world.getEncryptionKeyForRun?.(runId))).toBe(
          Buffer.from(expected).toString('hex')
        );
        expect(kms.commandCalls(DecryptCommand)).toHaveLength(1);
      } finally {
        await done();
      }
    });

    it('creates its own KMS client when the given clients have none, and destroys it on close', async () => {
      const destroy = vi.spyOn(KMSClient.prototype, 'destroy');
      const { world, done } = setUp(false);
      try {
        expect(await world.getEncryptionKeyForRun?.(runIdAt(T0))).toHaveLength(
          32
        );
        expect(destroy).not.toHaveBeenCalled();
        await world.close();
        expect(destroy).toHaveBeenCalledTimes(1);
      } finally {
        destroy.mockRestore();
        await done();
      }
    });

    it('leaves a KMS client it was given open on close', async () => {
      const { world, done } = setUp(true);
      const destroy = vi.spyOn(KMSClient.prototype, 'destroy');
      try {
        await world.close();
        expect(destroy).not.toHaveBeenCalled();
      } finally {
        destroy.mockRestore();
        await done();
      }
    });

    it('fails start() when the unwrap fails, and never falls back to plaintext', async () => {
      const { world, kms, done } = setUp(
        true,
        kmsError('AccessDeniedException', 'not authorized')
      );
      try {
        await expect(world.start()).rejects.toThrow(
          /entry "kms-1" with AWS KMS \(AccessDeniedException\)/
        );
        await expect(
          world.getEncryptionKeyForRun?.(runIdAt(T0))
        ).rejects.toThrow(/AccessDeniedException/);
        // start() shares the unwrap createWorld() started; once it failed it
        // is forgotten, and the key call asks KMS again.
        expect(kms.commandCalls(DecryptCommand)).toHaveLength(2);
      } finally {
        await done();
      }
    });
  });
});
