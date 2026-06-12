# ADR-014: Shared UNOOSA Designators and Matcher Behavior

## Status

Accepted, 2026-06-12.

## Context

End to end validation of the v0.5.0 canonical pipeline against
real data surfaced an issue with the COSPAR exact match pass.
The pass produced 105 spurious row duplicates because it assumed
a 1:1 relationship between UNOOSA designators and Celestrak
OBJECT IDs that does not hold in practice.

Empirical observation of the UNOOSA dataset (snapshot of
2026-05-14, 24,866 rows) revealed two categories of shared
designators:

### Category 1: Explicit shared designators (asterisk)

895 rows carry an International Designator ending with `*`
(e.g., `2025-313*`, `2018-092*`). Of these:

  - 319 have full data (name, country, launch date)
  - 576 are placeholders without name or national designator

The asterisk appears to be a UNOOSA convention to mark a designator
that groups multiple objects from the same launch, but we have not
found any official UNOOSA documentation that defines this symbol.
We submitted a formal inquiry to UNOOSA via their contact form on
2026-06-12 (Sender Information form, category "Space Object
Registration") asking for a definitive reference. Response
pending.

### Category 2: Implicit shared designators (duplicates without asterisk)

64 International Designators appear in more than one row of the
UNOOSA snapshot without any marker. Examples:

  - `2023-003` appears 3 times: Tianmu-1 01, Tianmu-1 02, VSAT-01
    (all China, same launch date)
  - `2022-080B` appears 2 times: MT CUBE-2 (France), GREENCUBE
    (Italy). Both real CubeSats from the same Vega launch but
    sharing a UNOOSA designator.

The Celestrak SATCAT has none of these duplicates. Each Celestrak
OBJECT_ID is unique. For shared UNOOSA designators, Celestrak
assigns individual designators (A, B, C, ...). Example for
`2023-003`: Celestrak has `2023-003A` through `2023-003E`.

## Decision

### Principle: describe, do not infer

Until UNOOSA confirms the official semantics of the asterisk, the
pipeline treats both categories as observable data facts without
inferring intent. The canonical schema gets a new column
`unoosa_designator_flag` with three possible values:

  - `"asterisk"` if the designator ends with `*`
  - `"shared"` if the designator (without asterisk) appears more
    than once in the UNOOSA snapshot
  - `null` otherwise

This flag is derived during canonical construction, not provided
by UNOOSA. It documents what we observe in the data and lets
downstream consumers filter, group, or report on these cases
without re-deriving the classification.

### Matcher behavior

The COSPAR exact match pass excludes rows where
`unoosa_designator_flag` is not null. These rows skip directly to
the name and launch date pass, then the fuzzy name pass. If they
do not match in either pass, they end up as `unmatched_unoosa`
with all their original UNOOSA data preserved.

Justification:

  - For asterisk designators, Celestrak does not use asterisks
    in OBJECT_IDs. An exact COSPAR match is mathematically
    impossible, so excluding asterisk rows from the COSPAR pass
    loses no valid matches.
  - For shared designators without asterisk, Celestrak assigns
    individual A/B/C designators per object. A UNOOSA row with
    designator `2023-003` cannot match exactly with any Celestrak
    row (which would be `2023-003A`, `2023-003B`, etc.), so
    excluding them from the COSPAR pass also loses no valid
    matches.
  - Both categories can still match correctly through the name
    based passes when the object name is published in both
    sources.

### Schema bump

Adding `unoosa_designator_flag` is a backward compatible change to
the canonical schema. Per ADR-008 (schema evolution), the schema
version is bumped from `1.0.0` to `1.1.0`.

## Consequences

### Positive

  - The 105 row assertion failure in the matcher resolves naturally
    because the COSPAR pass no longer produces N:1 duplicates.
  - Canonical consumers can identify and handle shared designators
    explicitly by filtering on `unoosa_designator_flag`.
  - The decision is reversible. If UNOOSA replies with an official
    definition of the asterisk, v0.6.0 can revise the semantics
    while keeping the column.
  - All UNOOSA data is preserved. Nothing is dropped from the
    canonical output, just routed through different match passes.

### Negative

  - The 319 rows with asterisk plus data (real objects like
    TriSat-1/2/3/4) will only match by name or fuzzy, not by
    COSPAR. Match rates for this subset depend on name quality.
    For TriSat objects this is fine because they have full names.
    For Chinese launches with placeholder names like `OBJECT A`
    in Celestrak, these UNOOSA rows will likely end up as
    `unmatched_unoosa`. This reflects reality, not a bug.

### Neutral

  - The new `unoosa_designator_flag` column is null for the
    23,991 designators that appear exactly once and do not end
    in asterisk. The vast majority of UNOOSA rows are unaffected.

## References

  - ADR-008: Canonical schema evolution policy.
  - ADR-009: Canonical schema shape (v1.0.0 baseline).
  - End to end validation runs on 2026-05-13 and 2026-05-14.
  - Empirical verification of UNOOSA data against Kaggle ground
    truth (matching row counts, no scraper bug).
  - UNOOSA inquiry submitted 2026-06-12, response pending.
