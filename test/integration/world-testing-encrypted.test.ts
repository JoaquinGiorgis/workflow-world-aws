/**
 * The `@workflow/world-testing` suite at spec 8 with encryption on: every
 * app server has `WORKFLOW_AWS_ENCRYPTION_KEYS`, so the runtime encrypts
 * the runs' inputs, outputs, hook payloads and stream chunks before they
 * reach the World. See `world-testing-suite.ts`.
 *
 * The suite reads run outputs with `hydrateWorkflowReturnValue(output,
 * runId, undefined)`, as for an unencrypted World. Here that function
 * decrypts instead, with the key a World of its own resolves from the same
 * variables (the suite's modules are inlined for that, in
 * `vitest.integration.config.ts`), and counts what it saw: the file fails
 * unless outputs were encrypted and none was stored in plaintext.
 */
import { afterAll, expect, vi } from 'vitest';
import { registerWorldTestingSuite } from './world-testing-suite.js';

const outputs = vi.hoisted(() => ({ encrypted: 0, plaintext: 0 }));

vi.mock('@workflow/core/serialization', async (importOriginal) => {
  const original =
    await importOriginal<typeof import('@workflow/core/serialization')>();
  const { importKey } = await import('@workflow/core/encryption');
  const { isEncryptedData } = await import(
    '@workflow/core/serialization-format'
  );
  const { createWorld } = await import('../../src/index.js');
  return {
    ...original,
    hydrateWorkflowReturnValue: async (
      ...args: Parameters<typeof original.hydrateWorkflowReturnValue>
    ) => {
      const [value, runId, key, ...rest] = args;
      if (key !== undefined || !(value instanceof Uint8Array)) {
        return original.hydrateWorkflowReturnValue(...args);
      }
      if (!isEncryptedData(value)) {
        outputs.plaintext++;
        return original.hydrateWorkflowReturnValue(...args);
      }
      // The test's own WORKFLOW_AWS_* variables, as its server had them.
      const reader = createWorld();
      try {
        const raw = await reader.getEncryptionKeyForRun?.(runId);
        if (!raw) throw new Error(`No key for the encrypted run ${runId}`);
        outputs.encrypted++;
        return original.hydrateWorkflowReturnValue(
          value,
          runId,
          await importKey(raw),
          ...rest
        );
      } finally {
        await reader.close();
      }
    },
  };
});

await registerWorldTestingSuite(8, { encrypted: true });

afterAll(() => {
  expect(outputs.plaintext).toBe(0);
  expect(outputs.encrypted).toBeGreaterThan(0);
});
