# MySQL / PostgreSQL six-version type conversion protocol v0.4

Derived from the [six-version protocol map](https://github.com/songyuhao95/database_sync_tool/issues/68) and its [input](https://github.com/songyuhao95/database_sync_tool/issues/70), [Sink](https://github.com/songyuhao95/database_sync_tool/issues/71), [outcome](https://github.com/songyuhao95/database_sync_tool/issues/72), and [qualification](https://github.com/songyuhao95/database_sync_tool/issues/73) decisions. This specification supersedes the mandatory per-field risk-confirmation and common-converter behavior in earlier compatibility specifications; it does not delete their source-capture evidence or type inventory.

## Problem Statement

A user cannot reliably start a MySQL-to-PostgreSQL or PostgreSQL-to-MySQL task for every table-storable type. Some fields are disabled, the selected target representation is unclear, and a successful SQL statement can still silently change a value. A public conversion crate currently makes conversion policy shared across targets even though each target version must choose and execute its own SQL. Existing v0.3 Change Events do not carry a durable source-definition reference adequate for general replay across schema changes.

## Solution

For MySQL 5.7/8.0/8.4 and PostgreSQL 15/16/17, a Source publishes a versioned, database-neutral v0.4 Change Event stream with immutable type definitions. Each Sink independently recommends a target column type based on the source definition, probes the user's precreated target table, and applies the complete source transaction with parameterized SQL. A semantic value uses a target-native representation when available, otherwise a reversible public-value carrier. A value without decoded semantics uses an integrity-checked source-representation carrier. The UI names the recommended target type and clearly distinguishes native value, public-value carrier and source-representation preservation. An incompatible target column blocks with a precise repair message. Ordinary native changes/warnings may commit with an atomic outcome record; carriers and row locators retain strict verification.

## User Stories

1. As a task creator, I want the target's recommended type displayed for every source field, so that I can create compatible target tables.
2. As a task creator, I want a field with a viable carrier to remain selectable, so that lack of a native target type does not automatically discard data.
3. As a task creator, I want native values and stored carriers labeled differently, so that I know what operations are available in the target database.
4. As a task creator, I want a mismatched precreated column to show its actual and required type, so that I can correct it.
5. As a task creator, I want no mandatory per-field risk checkbox, so that automatic conversion does not turn into a manual approval process.
6. As a task operator, I want tasks to stop before writing when a required target extension or custom type is missing, so that the remedy is clear.
7. As a task operator, I want a task to resume from its durable target checkpoint, so that restart cannot duplicate a committed transaction.
8. As a task operator, I want an old task to migrate only when its historical source definition can be verified, so that current schema does not reinterpret old events.
9. As a task operator, I want the exact event, codec and Sink rule versions pinned, so that an upgrade does not silently change conversion of the same event.
10. As a task operator, I want ordinary field warnings and value changes recorded durably, so that successful SQL is not misreported as lossless replication.
11. As a task operator, I want an explicit “written but unverified” result when the Sink cannot compare a native value, so that the report does not overclaim.
12. As a task operator, I want carrier bytes or tagged values verified by readback, so that storage failure cannot be hidden behind a successful statement.
13. As a task operator, I want an UPDATE/DELETE row locator verified after conversion, so that another row cannot be modified.
14. As a task operator, I want a legitimate source key update applied when old and new identities are verified, so that key changes remain possible.
15. As a task operator, I want a failed source transaction and its checkpoint rolled back together, so that restart replays the whole transaction.
16. As a task operator, I want CommitUnknown resolved against target metadata before replay, so that a lost acknowledgement cannot cause duplicate writes.
17. As a task operator, I want MySQL SET members represented by labels and exact Decimal values preserved in events, so that the Sink need not guess from vendor ordinals or rounded strings.
18. As a task operator, I want PostgreSQL arrays, domains and custom types to carry their definition and structural evidence, so that the Sink can choose native input or a faithful carrier.
19. As a task operator, I want extension and UDT types on my actual server discovered dynamically, so that a fixed list does not silently omit them.
20. As a task operator, I want a per-type qualification result for each of the six Sources and six Sinks, so that “all types” has inspectable evidence.
21. As a reviewer, I want offline results for all 36 Source×Sink directions with representation class, so that adapter composition is tested without claiming 36 live routes.
22. As a reviewer, I want live capture/apply and representative route results separated, so that missing servers or extensions remain visible as REQUIRES_LIVE.
23. As a developer adding a type or version, I want only that version's Source/Sink implementation to change when the public event semantics already cover it, so that source-target pair code does not grow quadratically.
24. As a developer, I want the common conversion crate removed after cutover, so that production has one Sink-owned interpretation path.

## Implementation Decisions

1. The event wire format is `cdc.change-event-json.v0.4`, and target interpretation uses the separately versioned `cdc.type-conversion.v1` contract. Change Event stays database-independent and contains no target type, target SQL or source-target pair dispatch.
2. Sources publish immutable table/column definition records before referencing rows. Each row references the definition fingerprint effective at its source cursor. The reader resolves definition history before yielding a complete transaction and rejects missing or conflicting definitions. Retain definitions for the lifetime of replayable rows.
3. Definitions bind exact native declaration/parameters, source object lineage, LogicalType where decoded, optional source-proven Value Domain, key/nullability/generated metadata, source connector/codec/build/environment and canonical fingerprint. A missing Value Domain is unknown; neither the source product name nor sampled rows may substitute for it when selecting a native target type. Datum presence distinguishes Value, SQL NULL, Unchanged, Unavailable and source representation. Source representations include integrity and source-type evidence but do not imply source-native value recovery.
4. Each versioned Sink recommends exactly one preferred representation from the source definition and operation contract: native type first, reversible LogicalValue carrier second, source-representation carrier only for an undecoded envelope. No data sample chooses the type. Each recommendation includes native column declaration, key parameters, input-expression identity, required target conditions, representation class and explanatory text.
5. A Sink probes the target catalog and session. Proven type aliases are acceptable; a genuinely different existing column blocks activation or resume with required and observed types. The application never edits target DDL. Custom/extension-native paths require the target type, input function and extension to exist. SQL values are bound as parameters; generated identifiers/types/functions are validated and quoted by the Sink.
6. Carrier use for key, unique or row-locator fields requires deterministic full-value equality and target indexing/constraint support. Otherwise the route blocks. A source key change may proceed only when old and new target identities and the affected row are verified.
7. A target SQL success alone means accepted input. Native outcomes are `NATIVE_EQUIVALENT`, `NATIVE_CHANGED`, or `NATIVE_UNVERIFIED`; carrier outcomes are `LOGICAL_CARRIER_VERIFIED` and `SOURCE_REPRESENTATION_VERIFIED`; SQL NULL uses `SQL_NULL_VERIFIED` after exact in-transaction NULL readback. A native-only INSERT without a deterministic readback locator may commit as `NATIVE_UNVERIFIED`; it must not claim NULL verification. Warnings/notices are independent diagnostics, never automatic equivalence evidence. MySQL keeps strict SQL mode but ordinary warnings no longer automatically roll back; a Sink retrieves diagnostics before a later statement can overwrite them. Missing diagnostic access is reported, not treated as no warnings.
8. DML, carrier/key checks, a durable per-source-transaction conversion-outcome summary and the target checkpoint commit in one target transaction. The summary uses `summary_format: cdc.conversion-outcome.v1`; replay must reject this format if its `fields` records are missing or differ. A legacy unversioned summary without `fields` is accepted only when all transaction-level identity fields match. Ordinary field changes and warnings may commit with the summary. SQL rejection, carrier mismatch, ambiguous locator or invalid plan rolls back the complete transaction and does not advance the checkpoint. CommitUnknown is resolved from authoritative target records before any replay.
9. A task revision pins event generation, Source codec/mapping, Sink rule/renderer, source definition and target catalog/build/extension/session fingerprints, selected representation and plan digest. On restart or metadata change the worker rechecks them at a complete-transaction boundary. An old task migrates automatically only with verified historical definition and target evidence; otherwise it blocks without skipping or resetting progress.
10. Web preflight, activation and runtime consume the same Sink recommendation/plan. Web shows required target type, current type, representation class, warning/change/unverified status and actionable block reason. Existing mandatory risk confirmation no longer gates task selection or start.
11. The shared type-conversion crate is removed from production after all six Sink adapters implement and pass the protocol; no hidden common-conversion fallback remains.
12. Scope remains one-way incremental DML with precreated target tables. The protocol may refer to changing source definitions for replay, but it does not implement target DDL or full snapshot sync.

## Testing Decisions

The primary observable seam is the public SourceAdapter → validated v0.4 Change Event → SinkAdapter boundary, exercised with the same source fixtures across all six Sinks and with real target databases. Tests assert generated recommendations, SQL parameters, stored values/carriers, outcome records and target checkpoint; they do not pin private helper call order.

1. Test v0.4 definition-before-row ordering, fingerprint/cursor binding, JSON replay, schema changes, presence states, exact value and envelope validation, and v0.1–v0.3 compatibility without invented evidence.
2. For all built-in declarations and parameter axes of six versions, test Source capture and each Sink's recommended type; discover installed extension/UDT and unmatched declarations from live catalogs. A family-level fixture is insufficient for a per-declaration receipt.
3. Test native recommendations, catalog-equivalent aliases, target mismatches, missing extension/input function, safe parameterization, three representation classes, reversible carrier readback and raw-envelope integrity.
4. Exercise MySQL warnings and silent rounding, PostgreSQL numeric/JSON changes, native-unverified labeling, normal key updates, key ambiguity, target errors and carrier corruption. Verify conversion-outcome summary and checkpoint atomically reflect commit or rollback.
5. Inject connection loss before and after COMMIT, stop, duplicate delivery, stale plan and all CommitUnknown resolutions through the production recovery seam. A fake executor test does not replace real driver commit evidence.
6. Run offline 36-direction matrices, independent live suites for six Sources and six Sinks, and separately named representative live routes. Reports distinguish executed live routes from composed Source/Sink evidence and keep absent credentials/extensions as REQUIRES_LIVE.
7. The all-types gate is true only when every built-in declaration and each type discovered in the live fixture catalogs has source capture and all-six-Sink representation/readback evidence, no missing tests or catalog enumeration, and passing transaction recovery. The report distinguishes native equivalent/changed/unverified, logical carrier, source representation, blocked and unsupported; it never calls carrier storage native compatibility.
8. After switching Web/runtime, run workspace format, tests, Clippy, the qualification runner, and a clean dependency-tree check proving the common conversion crate is absent. Preserve test credentials outside checked-in reports.

## Out of Scope

- DDL capture/application and automatic creation or alteration of target tables.
- Full snapshot synchronization and bidirectional conflict resolution.
- Database versions other than MySQL 5.7/8.0/8.4 and PostgreSQL 15/16/17.
- A claim that storing a source representation in a carrier gives the target database that source type's native operators.

## Further Notes

The existing type inventory and six-version qualification runner are useful starting points, but their mandatory risk-confirmation and `REQUIRES_LIVE_CATALOG_ENUMERATION` states do not satisfy this specification. The current application still writes v0.3 and has a shared conversion crate; the specification is not an implementation report. Prior research: [six-version target behavior](../research/issue-69-type-conversion-protocol.md). The four accepted protocol decisions live in [input](../decisions/type-conversion-event-input-v04.md), [Sink](../decisions/type-conversion-sink-selection.md), [outcomes](../decisions/type-conversion-apply-outcomes.md), and [migration/qualification](../decisions/type-conversion-version-and-qualification.md).
