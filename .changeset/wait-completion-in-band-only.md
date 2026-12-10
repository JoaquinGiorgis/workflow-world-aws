---
"@joaquingiorgis/world-aws": patch
---

Refuse an out-of-band `wait_completed` on a spec 9 (single-orchestrator) run with 409 `wait-completion-in-band-only`, as world-postgres, world-local and world-vercel do and as the `@workflow/world` 5.4.4 conformance suite checks. `@workflow/world` 5.4 mints spec 9 runs by default for this World, where 5.2 minted spec 8; this release was tested with `@workflow/world` 5.4.4.
