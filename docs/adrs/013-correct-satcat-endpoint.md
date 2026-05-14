# ADR-013: Correct SATCAT endpoint to the static file URL

## Status

Accepted — 2026-05-13.

## Context

ADR-011 specified that Celestrak ingestion would use two query API
endpoints:

  - GP: `https://celestrak.org/NORAD/elements/gp.php?GROUP=active&FORMAT=csv`
  - SATCAT: `https://celestrak.org/satcat/records.php?FORMAT=CSV`

The reasoning was that both query APIs share the same operational
discipline (rate-limit headers, "data has not updated since" 403
responses), and using them consistently makes future stewardship
policy enforcement uniform.

This reasoning was a hypothesis. It was never validated against the
actual SATCAT query endpoint with a request that expected the full
catalog.

## Discovery

During the first end-to-end run of `scripts/run_canonical.py` on
2026-05-13, the SATCAT fetch returned a successful HTTP 200 response
with a body containing only the CSV header (one line, 0 data rows).
The validator correctly rejected the empty DataFrame:

```
ERROR: canonical flow failed:
CelestrakSatcatSchemaValidationError(
    'refusing to validate an empty Celestrak SATCAT DataFrame'
)
```

Manual verification with `curl` confirmed:

  - `https://celestrak.org/satcat/records.php?FORMAT=CSV` returns
    1 line (header only) when called with `FORMAT=CSV` and no
    additional filters (e.g. no `CATNR`, `NAME`, or `GROUP`).
  - `https://celestrak.org/pub/satcat.csv` returns 68,982 lines
    (the full catalog).

The `records.php` query endpoint appears to require at least one
filter parameter to return data. Without filters, it returns an
empty body — not a 400 or 404, just an empty success response.
This is consistent with the endpoint's design as a query API for
narrow lookups, not for full-catalog downloads.

The empirical exploration in
`notebooks/exploration/satcat_discovery.ipynb` had always used
`/pub/satcat.csv` (the correct URL); ADR-011 introduced the API
URL as part of an unvalidated architectural preference.

The contract test
`tests/contract/test_celestrak_satcat_real.py` did not catch this
because it reads from a static fixture file on disk
(`tests/fixtures/celestrak_satcat_real.csv`), not from a live
endpoint. The fixture was downloaded manually from `/pub/satcat.csv`
when the test was first created, and matched the schema; the test
validated the schema, not the URL choice.

## Decision

Change the SATCAT ingestion endpoint to the static file:

  - `SATCAT_ENDPOINT_URL = "https://celestrak.org/pub/satcat.csv"`
  - Remove the `FORMAT=CSV` query parameter (the static file is
    already in CSV format; no parameters are accepted).

The `User-Agent` header (`orbital-stack/0.5.0
(+https://github.com/Sinnick4r/orbital-stack)`) remains unchanged.
Celestrak's stewardship documentation applies to all endpoints,
not just the query API; the static file route is documented for
exactly this kind of bulk download.

GP ingestion is unaffected by this decision and continues to use
the query API at `gp.php` with `GROUP=active`. Empirical evidence
on 2026-05-13 showed that GP works correctly with the query API
(15,423 rows returned for `GROUP=active`); the bug is specific to
SATCAT.

## Consequences

### Positive

- The pipeline works end to end. Without this fix, no canonical
  snapshot can be produced.
- The endpoint choice now matches the documentation and exploratory
  notebook from the start of Fase 2.
- The `records.php` query API remains available for future use if
  we want narrow lookups by NORAD ID or name (not the v0.5.0 use
  case, but a possibility for v0.6.0+).

### Negative

- A small inconsistency between GP (query API) and SATCAT (static
  file) ingestion. The shared `_http.py` client still applies the
  same User-Agent and 403 handling to both, so operationally they
  are still uniform.

### Neutral

- The contract test continues to validate against a static fixture;
  it provides no protection against this class of bug. Adding a
  live-endpoint smoke test is deferred to post-v0.5.0 as explicit
  technical debt. Such a test must be cached in CI to avoid
  hammering Celestrak — that work is non-trivial and out of scope
  for v0.5.0.

## Lessons

- Architectural decisions involving external endpoints must be
  validated against the live endpoint before the ADR is accepted,
  not after.
- A contract test that reads from a local fixture provides schema
  protection but no URL protection. The fixture and the URL must
  both be exercised to give full coverage. This is not new
  knowledge but was overlooked during ADR-011.

## References

  - ADR-011: Celestrak two-endpoint split.
  - `notebooks/exploration/satcat_discovery.ipynb`: exploratory
    notebook that always used the correct URL.
  - `scripts/run_canonical.py`: the end-to-end run that surfaced
    the bug.
  - https://celestrak.org/satcat/satcat-format.php: Celestrak's
    SATCAT documentation (lists `/pub/satcat.csv` as the canonical
    download URL).
