# @joaquingiorgis/world-aws

## 0.2.0

### Minor Changes

- 0d0f190: Add end-to-end encryption: the World now provides the runtime's per-run keys from a list of root keys (`WORKFLOW_AWS_ENCRYPTION_KEYS` or `encryptionKeys`), each given in the clear or wrapped by AWS KMS and unwrapped once per process, or from a `getEncryptionKeyForRun` function. It stays off unless configured, so existing deployments and their data are unchanged.

### Patch Changes

- 88e7477: Refuse an out-of-band `wait_completed` on a spec 9 (single-orchestrator) run with 409 `wait-completion-in-band-only`, as world-postgres, world-local and world-vercel do and as the `@workflow/world` 5.4.4 conformance suite checks. `@workflow/world` 5.4 mints spec 9 runs by default for this World, where 5.2 minted spec 8; this release was tested with `@workflow/world` 5.4.4.

## 0.1.0

### Minor Changes

- 11663b1: First release: a Workflow SDK World on AWS.
  - Storage and streams on one DynamoDB table. Each event is committed in one transaction against a per-run counter, so event positions are dense and unique. Supports hook token conflicts and forced takeovers, hook retention, resume deduplication, atomic start Hooks, dynamic workflow code and the in-band fence, so spec 9 runs are available with `WORKFLOW_SPEC_VERSION=9`.
  - The queue on two SQS standard queues (workflow and step messages) with dead-letter queues: stable message ids across redeliveries, delays longer than 15 minutes, `idempotencyKey` deduplication for 24 hours, `queueBatch`, and startup recovery of the runs that have not ended, at most once per `recoveryIntervalSeconds` per table.
  - Worker mode: `world.start()` long-polls both queues in the app's process, with a heartbeat while a delivery runs and a graceful `close()` that waits for a start or recovery in progress.
  - Lambda mode: `createSqsLambdaHandler()` handles the events of an SQS event source mapping and answers `{ batchItemFailures }`, backing failed records off as the worker does. Near the invocation's deadline (`deadlineMarginMs`, 10 s by default) it starts no more records and reports the rest without a backoff, so only they are redelivered. It recovers runs on the first event of each process; where the queues can be idle, call `world.recover()` on a schedule as well. Functions that only send await `world.settled()` before answering, so idempotency keys are marked sent before Lambda freezes the process.
  - With a bucket, values too large for DynamoDB and queue messages over 256 KiB go to S3 and are read back transparently; without one, such writes fail with `PayloadTooLargeError`, and a bucket that does not exist or is in another region with `PayloadBucketError`.
  - Configuration through `createWorld()` options or `WORKFLOW_AWS_*` variables, validated up front. ESM only (`require()` works from Node.js 22.12). Tested with `@workflow/world` 5.2.0. The minimal IAM policy ships as `docs/iam-policy.json` (`@joaquingiorgis/world-aws/iam-policy.json`).
