# v0.4 per-declaration recommendation expectations

`expected.json` fixes the public recommendation fields for the 62 MySQL and
154 PostgreSQL columns in the live Source definitions under
`../v04-source-definitions/`. The test runs those declarations from all six
Source versions through all six versioned Sinks (3,888 recommendations). It
checks the target declaration, representation class, key parameters, input
expression identity and SQL expression, and required target conditions.

The three Source versions in each database family currently expose the same
test declarations. The expected input expression ID uses `{version}` so each
Sink still has to report its own version. The test also independently checks
high-risk rules for raw source envelopes, offset-bearing time, unsigned
64-bit integers, negative-scale decimals, UUIDs, non-finite-capable floats,
arrays, and PostgreSQL `jsonb` only when the Source proves exact decimal JSON
number decoding. MySQL JSON with IEEE-754 number variants stays in a tagged
logical carrier on PostgreSQL targets.

These expectations began as a snapshot of public Sink recommendations and
are a regression baseline, not proof that every recommendation is correct or
that the data survives a target write. The named semantic assertions and
separate live readback suites provide stronger evidence for their covered
types. New catalog declarations, changed Source definitions, and target
version differences require review before updating this file. Full v0.4
qualification still needs per-type target write/readback and recovery evidence.

The `mysql.json_double_v04_to_postgresql_sinks` live suite exercises MySQL
5.7/8.0/8.4 JSON containing IEEE-754 `0.125` and negative zero through each
PostgreSQL 15/16/17 Sink. It verifies the tagged carrier readback, durable
field outcome and binlog checkpoint on all nine routes. This is evidence for
the tested JSON values, not every possible JSON number or nesting shape.

The `postgresql.dynamic_types_v04_six_sinks` live suite captures recursive
PostgreSQL 15/16/17 fixtures, including installed hstore and PostGIS types,
and applies INSERT, UPDATE, and DELETE through each of the six v0.4 Sinks.
It checks tagged and raw carrier readback, durable outcomes, duplicate
delivery, and the target checkpoint. Its exact dynamic type receipts cover
the fixture columns; catalog enumeration alone does not qualify every
installed type for live target application.
The native SQL NULL fixture is checked after commit and included in PASS
receipts only when the Sink records an in-transaction `SQL_NULL_VERIFIED` result.
