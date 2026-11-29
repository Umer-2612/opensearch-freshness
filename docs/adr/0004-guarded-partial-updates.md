# 4. Order partial updates with a version-guarded script

Status: accepted

## Context

The `push-full` strategy relies on `version_type=external`: OpenSearch drops a write whose
version is not higher than the stored one, so a delayed message cannot undo a newer one. The
`_update` API does not accept external versions. Without another guard, `push-partial` would let a
late bulk resend overwrite a newer price.

## Decision

Every `push-partial` write is an `_update` with a short Painless script. It applies the fields only
when `params.version` is higher than the stored `version` field, and otherwise sets
`ctx.op = 'noop'`. Hot-lane changes send only `price`, `price_cents`, `stock`, `version`,
`event_ts` and `lane`. Bulk-lane resends send the whole document. Each request carries the full
document as `upsert`, so a change for a product that is not indexed yet still lands.

## Consequences

- The script compiles once and is cached, but it runs for every update. Its cost is part of the
  `push-partial` numbers.
- A partial update still rewrites the whole Lucene document inside OpenSearch: it reads the stored
  source, merges the fields and indexes the result. What it saves is network and client work, and
  only when documents are much larger than the changed fields.
- Out-of-order handling is checked by an integration test for every strategy.
