# v0.4 类型转换分版本票据映射

Status: 已批准并发布。领域票 #91–126，版本资格门 #83–85、#80–82，后续集成与总验收 #86–89。

Parent execution specification: #90
Protocol parent: #74
Completed tracer bullet retained as prior work: #75

| 目标 Sink | 类型领域票 A–F | 最终资格门 |
| --- | --- | --- |
| PostgreSQL 15 | #91–96 | #83 |
| PostgreSQL 16 | #97–102 | #84 |
| PostgreSQL 17 | #103–108 | #85 |
| MySQL 5.7 | #109–114 | #80 |
| MySQL 8.0 | #115–120 | #81 |
| MySQL 8.4 | #121–126 | #82 |

## Ticket construction

Every type-domain ticket is a Sink-version vertical slice through the public `POST /api/compatibility/preview` seam and the versioned Sink apply path. It adds recommendations and actual target behavior for its domain, including parameterized DML and readback where that representation requires it. It uses the canonical v0.4 fixtures for the six Sources and a narrow, domain-scoped qualification run. It does not claim that a Sink version has passed its final qualification gate.

Within one target version, the six domain tickets form a chain to keep the active change surface small. The final qualification ticket for that version waits for all six domain tickets and Source issues #76–79. The first ticket for the next target version waits for the previous version's final qualification ticket. This keeps the agreed target-version order strict while allowing the Source tickets to proceed independently.

For domain shorthand, the six slices are:

1. Numeric values and Boolean
2. UUID, text, binary and bit strings
3. ENUM/SET, JSON and XML
4. Date, time, timestamp and interval
5. Spatial, geometric and network values
6. Recursive, catalog-discovered, extension/custom values and source-representation carriers

## PostgreSQL 15

### PG15-A — Add PostgreSQL 15 numeric and Boolean representations

**Blocked by:** None (the #75 tracer bullet is complete).

**What it delivers:** Canonical events from all six Sources receive PostgreSQL 15-owned recommendations for numeric and Boolean values; Web preview reports the recommendation and actual target column, and a live PostgreSQL 15 Sink write is read back and classified.

### PG15-B — Add PostgreSQL 15 UUID, text, binary and bit representations

**Blocked by:** PG15-A.

**What it delivers:** The same preview-to-write/readback path covers UUID, text, binary and fixed/variable bit-string semantics, including declared bounds and encoding or padding behavior.

### PG15-C — Add PostgreSQL 15 ENUM/SET, JSON and XML representations

**Blocked by:** PG15-B.

**What it delivers:** The preview-to-write/readback path preserves enum/set labels and distinguishes normalized JSON values from source JSON text or XML representations.

### PG15-D — Add PostgreSQL 15 temporal representations

**Blocked by:** PG15-C.

**What it delivers:** The preview-to-write/readback path covers dates, local and offset times, timestamps, invalid source dates where represented, precision, infinity, and calendar interval components without inventing time-zone or duration semantics.

### PG15-E — Add PostgreSQL 15 spatial and network representations

**Blocked by:** PG15-D.

**What it delivers:** The preview-to-write/readback path covers qualified native spatial/geometric/network values and the required extension/catalog conditions, with explicit carrier or blocked outcomes where native behavior is not qualified.

### PG15-F — Add PostgreSQL 15 recursive and catalog-defined representations

**Blocked by:** PG15-E.

**What it delivers:** The preview-to-write/readback path covers arrays, composites, ranges/multiranges, domains, and discovered extension/custom types using qualified native input or a verified LogicalValue/source-representation carrier.

### Existing gate #83 — Qualify all PostgreSQL 15 Sink types

**Blocked by:** PG15-A through PG15-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A complete PostgreSQL 15 per-declaration qualification report over all six Source fixtures and applicable live Source evidence, including recommendation, actual target catalog preflight, apply/readback, outcome classification, checkpoint/recovery, and any `REQUIRES_LIVE` gaps. The gate remains open while any required evidence is missing.

## PostgreSQL 16

### PG16-A — Add PostgreSQL 16 numeric and Boolean representations

**Blocked by:** #83.

**What it delivers:** PostgreSQL 16 recommendations, Web preview, parameterized apply, readback and outcome classification for numeric and Boolean values from the six canonical Source fixtures.

### PG16-B — Add PostgreSQL 16 UUID, text, binary and bit representations

**Blocked by:** PG16-A.

**What it delivers:** The same path covers UUID, text, binary and fixed/variable bit-string semantics with PostgreSQL 16 catalog verification.

### PG16-C — Add PostgreSQL 16 ENUM/SET, JSON and XML representations

**Blocked by:** PG16-B.

**What it delivers:** The same path covers labels and document/text semantics with PostgreSQL 16's own target rules and readback.

### PG16-D — Add PostgreSQL 16 temporal representations

**Blocked by:** PG16-C.

**What it delivers:** The same path covers date/time/timestamp/interval boundaries and PostgreSQL 16 precision, offset and special-value behavior.

### PG16-E — Add PostgreSQL 16 spatial and network representations

**Blocked by:** PG16-D.

**What it delivers:** The same path covers spatial/geometric/network values, extension prerequisites and verified fallback/blocked outcomes on PostgreSQL 16.

### PG16-F — Add PostgreSQL 16 recursive and catalog-defined representations

**Blocked by:** PG16-E.

**What it delivers:** The same path covers arrays, composites, ranges/multiranges, domains and discovered extension/custom types on PostgreSQL 16.

### Existing gate #84 — Qualify all PostgreSQL 16 Sink types

**Blocked by:** PG16-A through PG16-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A PostgreSQL 16 per-declaration report with six-Source evidence, live target probe/apply/readback, result and recovery evidence, and explicit remaining gaps.

## PostgreSQL 17

### PG17-A — Add PostgreSQL 17 numeric and Boolean representations

**Blocked by:** #84.

**What it delivers:** PostgreSQL 17 recommendations, Web preview, parameterized apply, readback and outcome classification for numeric and Boolean values from the six canonical Source fixtures.

### PG17-B — Add PostgreSQL 17 UUID, text, binary and bit representations

**Blocked by:** PG17-A.

**What it delivers:** The same path covers UUID, text, binary and fixed/variable bit-string semantics with PostgreSQL 17 catalog verification.

### PG17-C — Add PostgreSQL 17 ENUM/SET, JSON and XML representations

**Blocked by:** PG17-B.

**What it delivers:** The same path covers labels and document/text semantics with PostgreSQL 17's own target rules and readback.

### PG17-D — Add PostgreSQL 17 temporal representations

**Blocked by:** PG17-C.

**What it delivers:** The same path covers date/time/timestamp/interval boundaries and PostgreSQL 17 precision, offset and special-value behavior.

### PG17-E — Add PostgreSQL 17 spatial and network representations

**Blocked by:** PG17-D.

**What it delivers:** The same path covers spatial/geometric/network values, extension prerequisites and verified fallback/blocked outcomes on PostgreSQL 17.

### PG17-F — Add PostgreSQL 17 recursive and catalog-defined representations

**Blocked by:** PG17-E.

**What it delivers:** The same path covers arrays, composites, ranges/multiranges, domains and discovered extension/custom types on PostgreSQL 17.

### Existing gate #85 — Qualify all PostgreSQL 17 Sink types

**Blocked by:** PG17-A through PG17-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A PostgreSQL 17 per-declaration report with six-Source evidence, live target probe/apply/readback, result and recovery evidence, and explicit remaining gaps.

## MySQL 5.7

### MySQL 5.7-A — Add MySQL 5.7 numeric and Boolean representations

**Blocked by:** #85.

**What it delivers:** MySQL 5.7 recommendations, Web preview, parameterized apply, readback and outcome classification for numeric and Boolean values from the six canonical Source fixtures.

### MySQL 5.7-B — Add MySQL 5.7 UUID, text, binary and bit representations

**Blocked by:** MySQL 5.7-A.

**What it delivers:** The same path covers UUID, text, binary and fixed/variable bit-string semantics with MySQL 5.7 catalog verification.

### MySQL 5.7-C — Add MySQL 5.7 ENUM/SET, JSON and XML representations

**Blocked by:** MySQL 5.7-B.

**What it delivers:** The same path covers enum/set labels, JSON/XML semantics, version-specific parameter binding and readback.

### MySQL 5.7-D — Add MySQL 5.7 temporal representations

**Blocked by:** MySQL 5.7-C.

**What it delivers:** The same path covers zero/incomplete dates, signed or over-24-hour times, precision, session time zone and other declared temporal boundaries.

### MySQL 5.7-E — Add MySQL 5.7 spatial and network representations

**Blocked by:** MySQL 5.7-D.

**What it delivers:** The same path covers qualified spatial/geometric/network values and explicit carrier or blocked outcomes for unsupported native behavior.

### MySQL 5.7-F — Add MySQL 5.7 recursive and catalog-defined representations

**Blocked by:** MySQL 5.7-E.

**What it delivers:** The same path covers structured LogicalValues, discovered/custom types and source-representation carriers without claiming unsupported native operators.

### Existing gate #80 — Qualify all MySQL 5.7 Sink types

**Blocked by:** MySQL 5.7-A through MySQL 5.7-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A MySQL 5.7 per-declaration report with six-Source evidence, live target probe/apply/readback, result and recovery evidence, and explicit `REQUIRES_LIVE` status for any absent distinct same-version Web Sink.

## MySQL 8.0

### MySQL 8.0-A — Add MySQL 8.0 numeric and Boolean representations

**Blocked by:** #80.

**What it delivers:** MySQL 8.0 recommendations, Web preview, parameterized apply, readback and outcome classification for numeric and Boolean values from the six canonical Source fixtures.

### MySQL 8.0-B — Add MySQL 8.0 UUID, text, binary and bit representations

**Blocked by:** MySQL 8.0-A.

**What it delivers:** The same path covers UUID, text, binary and fixed/variable bit-string semantics with MySQL 8.0 catalog verification.

### MySQL 8.0-C — Add MySQL 8.0 ENUM/SET, JSON and XML representations

**Blocked by:** MySQL 8.0-B.

**What it delivers:** The same path covers enum/set labels, JSON/XML semantics, version-specific parameter binding and readback.

### MySQL 8.0-D — Add MySQL 8.0 temporal representations

**Blocked by:** MySQL 8.0-C.

**What it delivers:** The same path covers zero/incomplete dates, signed or over-24-hour times, precision, session time zone and other declared temporal boundaries.

### MySQL 8.0-E — Add MySQL 8.0 spatial and network representations

**Blocked by:** MySQL 8.0-D.

**What it delivers:** The same path covers qualified spatial/geometric/network values and explicit carrier or blocked outcomes for unsupported native behavior.

### MySQL 8.0-F — Add MySQL 8.0 recursive and catalog-defined representations

**Blocked by:** MySQL 8.0-E.

**What it delivers:** The same path covers structured LogicalValues, discovered/custom types and source-representation carriers without claiming unsupported native operators.

### Existing gate #81 — Qualify all MySQL 8.0 Sink types

**Blocked by:** MySQL 8.0-A through MySQL 8.0-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A MySQL 8.0 per-declaration report with six-Source evidence, live target probe/apply/readback, result and recovery evidence, and explicit `REQUIRES_LIVE` status for any absent distinct same-version Web Sink.

## MySQL 8.4

### MySQL 8.4-A — Add MySQL 8.4 numeric and Boolean representations

**Blocked by:** #81.

**What it delivers:** MySQL 8.4 recommendations, Web preview, parameterized apply, readback and outcome classification for numeric and Boolean values from the six canonical Source fixtures.

### MySQL 8.4-B — Add MySQL 8.4 UUID, text, binary and bit representations

**Blocked by:** MySQL 8.4-A.

**What it delivers:** The same path covers UUID, text, binary and fixed/variable bit-string semantics with MySQL 8.4 catalog verification.

### MySQL 8.4-C — Add MySQL 8.4 ENUM/SET, JSON and XML representations

**Blocked by:** MySQL 8.4-B.

**What it delivers:** The same path covers enum/set labels, JSON/XML semantics, version-specific parameter binding and readback.

### MySQL 8.4-D — Add MySQL 8.4 temporal representations

**Blocked by:** MySQL 8.4-C.

**What it delivers:** The same path covers zero/incomplete dates, signed or over-24-hour times, precision, session time zone and other declared temporal boundaries.

### MySQL 8.4-E — Add MySQL 8.4 spatial and network representations

**Blocked by:** MySQL 8.4-D.

**What it delivers:** The same path covers qualified spatial/geometric/network values and explicit carrier or blocked outcomes for unsupported native behavior.

### MySQL 8.4-F — Add MySQL 8.4 recursive and catalog-defined representations

**Blocked by:** MySQL 8.4-E.

**What it delivers:** The same path covers structured LogicalValues, discovered/custom types and source-representation carriers without claiming unsupported native operators.

### Existing gate #82 — Qualify all MySQL 8.4 Sink types

**Blocked by:** MySQL 8.4-A through MySQL 8.4-F; Source evidence in #76, #77, #78 and #79.

**What it delivers:** A MySQL 8.4 per-declaration report with six-Source evidence, live target probe/apply/readback, result and recovery evidence, and explicit `REQUIRES_LIVE` status for any absent distinct same-version Web Sink.

## Existing integration and final qualification tickets

### #86 — Fix Web at v0.4 and migrate old tasks safely

**Blocked by:** #80, #81, #82, #83, #84 and #85.

**What it delivers:** Web creation, saved plan and safe old-task migration use the qualified version-owned recommendation and preserve checkpoint/history rules.

### #87 — Switch production path and remove common `type_conversion`

**Blocked by:** #76–86.

**What it delivers:** Production capture/apply/runtime use the v0.4 Sink-owned path with no hidden common-conversion fallback.

### #88 — Build all-type offline evidence and the 36-direction matrix

**Blocked by:** #76–86.

**What it delivers:** Complete per-declaration Source and Sink receipts, an honest offline 6×6 matrix, and recovery evidence without overstating live routes.

### #89 — Complete six-version live final qualification

**Blocked by:** #87 and #88.

**What it delivers:** Final report for six live Source and six live Sink components, representative routes, recovery behavior, and explicit unqualified/live-missing gaps.
