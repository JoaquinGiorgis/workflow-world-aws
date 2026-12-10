---
"@joaquingiorgis/world-aws": minor
---

Add end-to-end encryption: the World now provides the runtime's per-run keys from a list of root keys (`WORKFLOW_AWS_ENCRYPTION_KEYS` or `encryptionKeys`), each given in the clear or wrapped by AWS KMS and unwrapped once per process, or from a `getEncryptionKeyForRun` function. It stays off unless configured, so existing deployments and their data are unchanged.
