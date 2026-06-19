# ADR-015: orbit_gap Reports by Year Without Filtering Registration Lag

## Status

Accepted, 2026-06-19.

## Context

The orbit_gap metric (PLAN.md 2.6) measures the registration gap:
objects physically in orbit that are not registered with the UN under
the 1976 Registration Convention. The first run over real canonical
data (snapshot 2026-06-19) produced gap counts heavily concentrated
in the most recent year:

  - gap_strict: 2,510 total, of which 1,719 (68%) fell in 2025.
  - gap_wide: 3,005 total, of which 2,122 (71%) fell in 2026.

This concentration is not evidence of a surge in non-compliance. It
is almost entirely an artifact of registration lag: a State registers
an object with the UN some time after launch (weeks to well over a
year), so recently launched objects appear "unregistered" simply
because the paperwork has not completed yet. An object launched in
2025 or 2026 has not had time to be registered through the normal
process.

The problem: we do not know the average registration lag. UNOOSA does
not publish it, and a formal inquiry sent on 2026-06-12 (about the
asterisk semantics, see ADR-014) has gone unanswered, so a request
for lag statistics is even less likely to be answered. Any cutoff we
apply to separate "real non-compliance" from "still in the normal lag
window" (e.g. "objects older than 2 years") would be our own
assumption, not a documented fact.

Empirically, looking past the recent-year noise reveals a more honest
picture. The non-registration *rate* (gap divided by total objects of
that year) is actually lowest in the recent megaconstellation era:

  - 2010-2013: rates of 9-18%.
  - 2020-2024: rates of 1.8-4.7%.

The absolute count rose in recent years only because launch volume
exploded (thousands of Starlink-era objects vs hundreds previously).
The rate fell. And a non-zero structural floor exists in every decade
back to the 1960s (objects decades old that were never registered and
never will be), which is genuine historical non-compliance with no
possible lag explanation.

## Decision

### orbit_gap does not filter registration lag

orbit_gap computes counts grouped by year and emits them verbatim. It
does NOT apply any cutoff to exclude recent objects, and it does NOT
attempt to model or subtract registration lag. The lag is treated as
a matter of interpretation, handled in the narrative/presentation
layer (dashboard, dataset card), not in the computation.

### orbit_gap emits denominators, enabling rate-based interpretation

Alongside the two gap counts, orbit_gap emits the denominators
(`n_registered`, `n_payloads_celestrak`). This lets downstream
consumers compute the non-registration *rate* per year. The rate is
the honest framing: it neutralizes the launch-volume effect that
makes raw counts misleading, and it makes the registration lag
self-evident (recent years show an inflated rate purely because their
denominator has not filled in yet, which a reader can see directly).

### Rationale

  - **Keeps orbit_gap an objective fact.** "X objects of year Y were
    not registered as of this snapshot" is verifiable and free of
    assumptions. Baking in a lag cutoff would convert orbit_gap from a
    measurement into an opinion, and would hardcode an arbitrary
    threshold we cannot justify.
  - **Consistent with the project's "describe, do not infer"
    stance** (ADR-014). orbit_gap describes what is observed; the lag
    is an inference, kept separate and visible.
  - **The reader can adjust the assumption.** Because the output is
    per-year with denominators, anyone can apply their own lag window
    and recompute. A hardcoded filter would deny them that.
  - **Rate beats count for this question.** Reporting the rate avoids
    the false narrative ("non-compliance is surging") that the raw
    count suggests, and surfaces the true one (compliance rate
    improved in the megaconstellation era; a structural floor of
    historical non-compliance persists).

## Consequences

### Positive

  - orbit_gap stays simple, deterministic, and assumption-free.
  - The project gains two defensible findings instead of one
    questionable one: (1) a structural floor of decades-old
    unregistered objects with no lag explanation, and (2) the
    counterintuitive result that the non-registration rate fell in
    the megaconstellation era.
  - The metric is robust to the criticism "you cannot tell
    non-compliance from normal lag," because it does not claim to;
    it reports the data and lets rate and recency speak.

### Negative

  - The raw gap count by year is easy to misread if presented without
    the rate context. The narrative layer MUST present the rate, or
    at minimum flag recent years as lag-affected, to avoid the false
    "surge" reading. This is a documentation responsibility that now
    lives outside orbit_gap.

### Neutral

  - If UNOOSA ever publishes lag statistics, or if a future version
    models lag explicitly, that work can layer on top of orbit_gap's
    per-year output without changing the metric itself.

## References

  - PLAN.md 2.6: OrbitGap is the project's principal metric.
  - ADR-011: object_type_celestrak, the payload filter that prevents
    debris from inflating gap_wide (a separate but related "do not
    inflate the gap" decision).
  - ADR-014: "describe, do not infer" precedent, and the unanswered
    UNOOSA inquiry of 2026-06-12.
  - Exploratory analysis over canonical snapshot 2026-06-19.
