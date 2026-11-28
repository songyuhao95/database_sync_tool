# v0.4 live Source definition fixtures

These six files contain only `source_definitions[0]` from successful live
`all_types_capture_v04` receipts. The MySQL receipts are in
`data/qualification-archive/v04-live-mysql-float-boundary-source-20261017.zip`;
the PostgreSQL receipts are in
`data/qualification-archive/v04-live-pg-interval-native-20261017.zip`. The
table records both the receipt JSON hash and the checked-in fixture hash. Each
copied definition retains the Source fingerprint and codec version; the offline
test verifies the fingerprint before asking every Sink for its recommendation.

| Source | Receipt path in archive | Receipt SHA-256 | Fixture SHA-256 |
| --- | --- | --- | --- |
| mysql_5_7 | `type-evidence/mysql_5_7-1792222746674613900.json` | `b6b28e44ec9a90490147afba926e18dc30426e4afbe80ec0880fa761d17eebdc` | `4e7b1e1935672b6a9d473314282a1e559b8717acdd92c2879aef7737722df0e4` |
| mysql_8_0 | `type-evidence/mysql_8_0-1792222750671903700.json` | `8943ead8e1edcdd4b5a9d2d31ff8297472bf6d88a6c232f4f7c2484c567832b6` | `5c36fa116e812af8f2c45e690f818119e3bd1484913ffbde648e0c00ae9791b6` |
| mysql_8_4 | `type-evidence/mysql_8_4-1792222754636335800.json` | `7d320aa03936cc65705daf98c627aef675bfcb4b7ffd7c0ad5d67862e50f8141` | `64efb70e19a609af0daf8eda3b4ee6ce8da3b2fe9e37deda65007a6ae59ef00` |
| postgresql_15 | `20261017-002803-cc1e60bb/type-evidence/postgresql_15-1792168199672379200.json` | `4b6d13b5b08fc9a38166b0a92bf5d697139bb4d95f45e9de145c65009ac17c2f` | `73947dcd2eeda23ac509b352ef84256d8506179e6980211175aa419a0183242a` |
| postgresql_16 | `20261017-002653-61e4d708/type-evidence/postgresql_16-1792168066399124000.json` | `deafa4321f67db6b473ae0298deaaab1517996321f3578916d9de1d3a67f9213` | `7246647cd533d4662a210c2789ddcd8f2a623f9781f13b00bec85df48a77995d` |
| postgresql_17 | `20261017-003802-9fa462fe/type-evidence/postgresql_17-1792168799810123200.json` | `e552636ccc728f4a95a53851aa4b620b989e926208c7663fb3351b83e5717242` | `f2dcf9e010816f4dd6766bae3e11f2425734d26fae5412f50de625847076ac4f2` |

The fixtures exercise recommendations. The archive also contains live
PostgreSQL 15→16 and 17→17 Sink routes with external native readback and
durable checkpoint evidence. It does not establish all 36 directions.

The MySQL 5.7/8.0/8.4 live Source suites were rerun on 2026-10-17 and all
passed. Each source captured 62 columns, including `FLOAT(23)` and `FLOAT(24)`
as native `float` with a 32-bit logical type and `FLOAT(25)` as native `double`
with a 64-bit logical type. The successful MySQL-to-distinct-Sink suite covered
all 15 cross-version routes on 2026-10-17; its receipts are in
`data/qualification-archive/v04-live-mysql-all-types-cross-version-sinks-20261017.zip`.
After the review fixes, the three MySQL Source suites and all 15 routes were
rerun successfully. Their summaries, logs, and type evidence are archived in
`data/qualification-archive/v04-live-mysql-float-boundary-recheck-20261017.zip`
(SHA-256 `ED9E05678D238D3BDCF213234FAB4EF9D759AD16E4518107C2C164EA372B0C8A`).
The subsequent 2026-10-17 Source run also passed the per-version all-types
v0.4, DML/schema-change, and visible-catalog suites. Each version recorded 37
type families across protocol capture, semantic codec, Change Event, and live
axes; the catalog scans mapped 76, 84, and 78 visible declaration profiles for
MySQL 5.7, 8.0, and 8.4. All receipts are in
`data/qualification-archive/v04-live-mysql-source-alltypes-20261017.zip`
(SHA-256 `E7FB07042FBC3722277D7CACA05088C519234467072B318C16960E9703C99B46`).
The source definitions also preserve ordered column names, logical types,
value domains, key/unique metadata, nullability, generation, and collation.
PostgreSQL 15/16/17 were rerun on 2026-10-17;
all three passed. The 15 and 16 Sources prove a finite interval value domain.
The 17 Source does not claim that domain because its interval type admits
infinity. PostgreSQL 15/16 Sinks recommend native interval only with the
finite-domain proof; otherwise they recommend a tagged logical carrier.
PostgreSQL 17 Sink recommends native interval for the full domain; the 17→17
route captured positive infinity and checked its native value after a
parameterized write. This same-server route deliberately mapped the captured
table to an independent target table before planning. Its Sink receipt records
both definition fingerprints and the table mapping, so it can be linked to
the Source receipt without implying an unmodified replay. Table identity and
fingerprint change between runs because the tests create fresh fixture tables.

The 2026-10-17 PostgreSQL 15/16/17 Source run passed all nine all-types v0.4, recursive-catalog, and PostGIS suites. Each version captured 152 built-in types (including 76 catalog arrays), with 89 semantic values and 63 evidence-bound exact-text representations. Complete logs, summary, and type evidence are archived at `data/qualification-archive/v04-live-postgresql-source-v04-20261017.zip` (SHA-256 `2E1416E92A624E9AACDD3EBB94D24D5B01318AAD804193B1B91FB672419B6727`). Live catalog mapping covered 688, 652, and 656 types for PostgreSQL 15, 16, and 17.

After adding the MySQL Source schema snapshot and TABLE_MAP checks, all nine MySQL 5.7/8.0/8.4 all-types v0.4, DML/schema-change, and visible-catalog suites passed again on 2026-10-17. Full summaries, logs, and type evidence are archived in `data/qualification-archive/v04-live-mysql-source-schema-timeline-20261017.zip` (SHA-256 `5AC63F17325BF15276FFFF65E074BAC45CD31C8E412CBABAE42FE19010922437`).

After adding the historical-position DDL guard, the same nine MySQL Source suites passed on 2026-10-17. The DML/schema-change suite also verified that restarting from a cursor before `ALTER TABLE` fails before yielding rows when the definition history cannot be verified. Summaries, logs, and type evidence are archived in `data/qualification-archive/v04-live-mysql-source-backlog-guard-20261017.zip` (SHA-256 `3A67FA01A13EE0EBD9BE476F54C7C49722CA11DE147A023BC0D2E0028534C80E`). Historical GTID starts with a GTID set different from the server's current executed set also fail closed pending schema-history support.

After the GTID/query-matching review, the DML/schema-change suites also covered delayed event consumption across two signedness ALTERs with an intervening row transaction: capture stops before emitting the intermediate row when the catalog history cannot be matched. After adding comment-aware DDL detection and checkpoint-cursor schema-history validation for GTID restarts, all nine MySQL Source suites passed on the final code. Each GTID-enabled MySQL version also verified that an old GTID checkpoint paired with its saved binlog cursor rejects a restart when selected-table DDL occurred after that cursor. The final archive includes the new MySQL evidence and the unchanged PostgreSQL 15/16/17 live evidence: `data/qualification-archive/v04-live-source-schema-guard-final-20261017.zip` (SHA-256 `AA2970D267C82A083BCB04EC0D53390B5F6AB8C35BC441B017432DEF7B0AE643`). The Web worker's scan limit defaults to 100,000 events and can be raised with `CDC_MYSQL_SCHEMA_HISTORY_SCAN_EVENTS`.

On 2026-10-18, the six source-definition fixtures each qualified against all six live target catalogs and planned a complete v0.4 INSERT with one outcome record per declared column. This is a 36-direction catalog/plan smoke test: nullable fields use SQL NULL, so it does not establish value conversion, target readback, checkpoint recovery, or final all-type qualification. The two passing suite logs and summary are in `data/qualification-archive/v04-six-version-all-type-live-planning-final-20261018.zip` (SHA-256 `BA049C69DDAE5C33CE4751B848D3CED76B468DBE8E49C6E9E24F3FCA95282E56`).

The live Source DML runs for all six versions on 2026-10-18 also exported a replayable v0.4 JSON event corpus at `data/qualification-archive/v04-six-version-source-dml-corpus-20261018.zip` (SHA-256 `5D0E55380D777403CF455301C3A6DFD56206BEB5AB0EC3CE15387233300F394A`). It contains one file per MySQL 5.7/8.0/8.4 and PostgreSQL 15/16/17 source, each with three complete INSERT, UPDATE, and DELETE transactions. Each transaction was read back through `V04JsonReader` and compared with the live capture. MySQL rows cover 62 columns; PostgreSQL rows cover 154 built-in and catalog-array columns. The files contain synthetic row values and transient source table identities, so keep this corpus out of published qualification reports. This capture establishes reusable Source evidence; it does not establish any additional Source-to-Sink route, target readback, or checkpoint recovery.

On 2026-10-19, the checked-in `tests/fixtures/v04-source-transactions/` corpus was composed offline with 36 target probe sets captured from the live catalog/plan suites. The original compressed probe fixture had SHA-256 `B6DFE8244A41630B6AE234ABC838E46DAA0FB093658A298C6023C7FA5A1E72B0`. Before rebinding transient Source fingerprints, the matrix checks every source column against its earlier fixture and requalifies both versions' recommendations against the same target probes. All 36 directions planned INSERT, UPDATE, and DELETE (108 transactions); the INSERT plans bound 3,870 parameters, of which 3,638 received exact value checks. The remaining 232 native parameters are listed by column in the report, not counted as value-verified. The report, suite log, and summary are archived at `data/qualification-archive/v04-six-version-offline-plan-matrix-20261019.zip` (SHA-256 `0E0333ED550940DE067107F9B753D38BAB0E69CB737AC86106E15F5926F5C90D`). This is offline planning evidence, not 36 live apply/readback routes or transaction-recovery qualification.

On 2026-11-23, #95 refreshed only the six PostgreSQL 15 Sink probe sets in `tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz` from live catalog probes after network columns changed to native `cidr`, `inet`, `macaddr`, and `macaddr8`, and seven dimensioned MySQL geometry types gained qualified PostGIS `geometry` routes. Generic MySQL `GEOMETRY` remains a reversible logical carrier without a declared dimension/subtype guarantee. The other 30 probe sets retain their earlier captured evidence. The refreshed compressed fixture has SHA-256 `AB152B6FC26E9E58F7257F596BEED0C068C95FB4542BC217D595135A44B7D58E`. Its live source files are under `target/qualification/pg15-spatial-refresh/v04-target-probes/` on the qualifying workstation. The October archive describes the original fixture and results, not the refreshed version.

On 2026-11-24, #95 captured six supplemental transaction sets under `tests/fixtures/v04-spatial/`. The MySQL `live_generic_geometry_capture` tests record position-based binlog INSERT, UPDATE and DELETE for a generic `GEOMETRY`, including a two-dimensional SRID 3857 point near the Web Mercator coordinate limit. The PostgreSQL `postgis_geometry_geography_capture` tests record a pgoutput INSERT containing a three-dimensional SRID 3857 geometry and an SRID 4326 geography at longitude −180 and latitude 90. Set `CDC_SPATIAL_FIXTURE_DIR` to save the v0.4 JSONL files during these live tests. The offline matrix replays the captured definitions and verifies the reference system, dimensions and coordinates from WKB or EWKB. Network address fixtures remain in the all-types PostgreSQL corpus.

The live Source capture and target Probe export run logs and summaries are archived separately at `data/qualification-archive/v04-six-version-corpus-and-probe-capture-20261019.zip` (SHA-256 `E4DC101FB8C76A06D2E0DE03FB1E938B6757F5AD3E4CADBE932CADF4BC16FAD0`). The probe snapshot records target catalog evidence from those runs; its referenced fixture tables were cleaned up by the tests.

The 2026-10-19 offline matrix was tightened to require exact checks for every
INSERT parameter. It passed all 36 directions and 108 planned DML transactions;
all 3,870 bound INSERT parameters matched fixed expected values, with zero
unchecked native columns. The passing report, suite log, and summary are in
`data/qualification-archive/v04-six-version-offline-plan-matrix-exact-20261019.zip`
(SHA-256 `75877D79AE3E13350225CC97A3B220DA0EE457CD827881F6B846F615807BB70A`).
This remains offline planning evidence; it does not prove target execution,
stored-value readback, or checkpoint recovery for 36 live routes.

The PostgreSQL 15/16/17 built-in Source suite was rerun against MySQL
5.7/8.0/8.4 on 2026-10-19. All nine live INSERT routes passed with target
readback for carriers and selected native values, durable conversion outcomes,
and a one-transaction checkpoint. The summary, log, and nine route receipts
are in `data/qualification-archive/v04-live-postgresql-builtins-to-mysql-nine-routes-20261019.zip`
(SHA-256 `5F8E89384E917499A91DE59E8251F650DDA16CBE5AB5223C35752C2986D516D7`).
This does not qualify PostgreSQL-to-PostgreSQL routes or every native value
for external equivalence.

On 2026-10-20, a focused PostgreSQL 17 interval-infinity run passed against
PostgreSQL 15/16/17. The 15/16 Sinks stored an exact logical carrier and
recorded `LOGICAL_CARRIER_VERIFIED`; the 17 Sink used native interval with
external readback. Its three route receipts are archived in
`data/qualification-archive/v04-live-pg17-interval-to-three-pg-sinks-20261020.zip`
(SHA-256 `F0B470F8B60EEE33D188A3A7B7D82187CDDF03F07FFF819EBFE6A0BAE27DCF2D`).

The full PostgreSQL 15/16/17 built-in Source × PostgreSQL 15/16/17 Sink run
then passed all nine live INSERT routes, each with 154 source columns,
carrier/native readback as applicable, a durable conversion outcome, and an
idempotent target checkpoint. The PostgreSQL 17→15/16 interval field is a
logical carrier; all other routes retain native interval readback. The
summary, log, and nine route receipts are archived in
`data/qualification-archive/v04-live-postgresql-builtins-nine-pg-routes-20261020.zip`
(SHA-256 `3879603F01B78C3E6D58ED60413A87DAC453D93FF0583C651F5F6B5295456C0B`).
These live suites exercise INSERT; the offline matrix plans UPDATE and DELETE,
and the separate dynamic-type suites apply those operations live.

The single-instance fixture for each MySQL version cannot execute a
same-version MySQL Source→Sink route on that same server: `CheckpointWriter`
rejects a Source and Sink with the same server identity. A 2026-10-20 probe
reached this guard after the MySQL 5.7→PostgreSQL routes passed. The three
same-version MySQL directions remain offline-composed and require independent
target instances for live route evidence; the test does not bypass the guard.
The redacted failed-suite summary and log are archived in
`data/qualification-archive/v04-mysql-same-instance-guard-20261020.zip`
(SHA-256 `45AE477CD3661172775A35C64D8A1A6CD5E8A38DF259E9402792487F3B62EDA9`).
