# Files written by real DataStax Enterprise nodes

The tests of the DSE values of `storage_compatibility_mode` read these files through
`org.apache.cassandra.dsecompat.DseFixtures`. Each was written by a DSE node and copied unchanged, unless its section
says otherwise.

| Directory suffix | DSE build | `RELEASE_VERSION` |
|---|---|---|
| `dse-6.8.65` | 6.8.65, the public release | `4.0.0.6865` |
| `dse-6.9.26` | 6.9.26 (commit `0c77b67`) | `4.0.0.6926` |
| `dse-6.8.66` | 6.8.66, the public release | `4.0.0.6866` |
| `dse-5.1.51` | 5.1.51, the public release | `3.11.3.5151` |

The 6.8.65 files come from a three-node test cluster `dse-lab` (192.168.57.11-13, DC `dc1`). The 6.9.26
files come from three clusters: `nodes/dse-6.9.26/` from a two-node cluster on the loopback interface
(127.0.0.1 and 127.0.0.2, DC `Cassandra`, cluster `Test Cluster`), `sstables/` and `paxos/` from the
three-node cluster `dse-lab` at 192.168.57.11-13 running 6.9.26. The `node/` files come from single nodes (see
below).

## `nodes/<version>/`

DSE keeps node identity in msgpack files under `<metadata_directory>/nodes/`.

* `local`: a map with 29 keys (host id, tokens, DC, rack, release and DSE versions, addresses and
  ports, cluster name, bootstrap state, truncation records, ...). 6.8.65: `dc1`/`rack1`, cluster
  `dse-lab`, 8 tokens. 6.9.26: `Cassandra`/`rack1`, cluster `Test Cluster`, 8 tokens.
* `peers`: an array of 20-key maps, one per peer (6.8.65: two peers; 6.9.26: one peer). Host ids are
  msgpack arrays `[int64 msb, int64 lsb]`.
* `dse-6.9.26/peers-empty`: what a single node writes before it has any peer: an empty map (`80`).
  It does not depend on the version.
* `dse-6.9.26/local-after-truncate`: `local` after `TRUNCATE test_ks.c`; the `truncated_at` map holds
  one record keyed by the table id string `467ee541-b828-11f1-9f9f-754297a7ef99`, value
  `[timestamp ms, commit log segment id, position]` = `[1790262194516, 1790256233261, 253237]`
  (the plain `local` has an empty `truncated_at` map).

`dse-6.8.65` are the files of the first node (192.168.57.11, host id
`0c646ff5-7983-460a-9aad-b0cdd24df296`), taken while all three nodes ran DSE.

## `sstables/<version>-t/`

One flush of the collection table, written by the first node of each `dse-lab` cluster. Schema and
data, as run with `cqlsh` (keyspace `test_ks`, `SimpleStrategy` with replication factor 3):

```
CREATE KEYSPACE IF NOT EXISTS test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
CREATE TYPE IF NOT EXISTS test_ks.addr (street text, zip int);
CREATE TABLE IF NOT EXISTS test_ks.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, n bigint,
    s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) WITH CLUSTERING ORDER BY (ck ASC);
CREATE CUSTOM INDEX IF NOT EXISTS t_v_sai ON test_ks.t (v) USING 'StorageAttachedIndex';
-- for i in 1..100, for (j, ck) in (1, 'ck1'), (2, 'ck2'), with k = 2 * (i - 1) + j:
INSERT INTO test_ks.t (id, ck, fu, l, m, n, s, tp, u, v) VALUES (<i>, '<ck>', {street: 'Street<i>', zip: <100000 + i>},
    [<i>, <i + 1>, <i + 2>], {'m': <i>}, <100 * k>, <10 * i>, (<i>, 'tuple<i>'), {street: 'Avenue<i>', zip: <200000 + i>}, 'val<k>');
DELETE FROM test_ks.t WHERE id = 1;
DELETE v FROM test_ks.t WHERE id = 2 AND ck = 'ck1';
DELETE FROM test_ks.t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2';
```

followed by `nodetool flush test_ks`. The 200 inserted rows lose the two of partition 1 (partition
deletion) and the two of partition 3 (range deletion, inclusive at both ends); the cell deletion
removes no row. That leaves 196 live regular rows. The static row of partition 3 (`s = 30`) survives the
range deletion, so `SELECT count(*) FROM t` answers 197. In the 6.9.26 sstable, v is `'val<2 * i + j>'`
in every partition but 2, so `WHERE v = 'val50'` returns (25, ck2) from the 6.8.65 sstable and (24, ck2)
from the 6.9.26 one. Trie format `bb`, numeric generation 1, with the SAI components in the `aa` naming
(6.8.65, `SAI_...`) and the `ca` naming (6.9.26, `SAI+ca+...`).

## `schema/dse-6.8.65/sstables/`

A data directory of the second node of the 6.8.65 cluster (192.168.57.12) holding only
`system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`, as DSE 6.8.65 left it: trie `bb`
sstables with numeric generations, no snapshot or backup. Taken on 2026-10-02 from the running node with
`tar -C /var/lib/cassandra/data -cf - --exclude=snapshots --exclude=backups system_schema
system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`; the `system_schema` it also copied is left
out, as no test reads it. The grants are those DSE and the test setup made, among them the `PROXY.LOGIN`
and `PROXY.EXECUTE` grants DSE gives the creator of a role (`cassandra` on `roles/dseadmin`).

## `sai/dse-6.8.66/`

One flush of a table with an SAI index on long text values, written by the `docker.io/datastax/dse-server:6.8.66` image
on a single node on 2026-12-06, as run with `cqlsh`:

```
CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE ks.t100 (k int PRIMARY KEY, v text);
CREATE CUSTOM INDEX t100_v_idx ON ks.t100 (v) USING 'StorageAttachedIndex';
-- for k in 0..99, v = the first 200 hex digits of SHA-256('<k>-0'), SHA-256('<k>-1'), ... concatenated:
INSERT INTO ks.t100 (k, v) VALUES (<k>, '<v>');
```

followed by `nodetool flush ks`. Trie format `bb`, numeric generation 1, SAI in the `aa` naming. The footer checksum of
`SAI_t100_v_idx_TermsData.db` isn't the CRC32 of the bytes before it, as DSE 6.8 writes the terms of such an index; those
of the other SAI files are.

## `node/<version>/`

What a single DSE node left after `nodetool drain`, for `dse-6.8.66` (`RELEASE_VERSION` `4.0.0.6866`) and
`dse-6.9.26`: the `docker.io/datastax/dse-server` image of that release, started with `CLUSTER_NAME=dse_fixture`,
`NUM_TOKENS=1`, `DC=dc1`, `RACK=rack1` and `GossipingPropertyFileSnitch`, on 2026-12-04. Copied: the data directories
`system_schema`, `system_auth` and `ks` (snapshots left out), and `nodes/local` of the metadata directory. The schema, as
run with the Python driver after the start:

```
CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE KEYSPACE ks_nts WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};
CREATE TYPE ks.addr (street text, zip int);
CREATE TABLE ks.t (id int, ck text, v text, n int, u frozen<addr>, l list<int>, m map<text, int>, s int static,
    gone text, PRIMARY KEY (id, ck)) WITH comment = 'fixture';
ALTER TABLE ks.t DROP gone;
CREATE CUSTOM INDEX t_v ON ks.t (v) USING 'StorageAttachedIndex';
CREATE INDEX t_n ON ks.t (n);
CREATE TABLE ks.c (k int PRIMARY KEY, c counter);
CREATE TABLE ks_nts.kv (k text PRIMARY KEY, v blob) WITH compaction = {'class': 'LeveledCompactionStrategy'}
    AND gc_grace_seconds = 3600;
-- 6.9.26 only
CREATE TABLE ks.vec (k int PRIMARY KEY, e vector<float, 3>);
CREATE CUSTOM INDEX vec_e ON ks.vec (e) USING 'StorageAttachedIndex';
```

then, for i in 1..20, `INSERT INTO ks.t (id, ck, v, n, u, l, m, s) VALUES (<i>, 'ck', 'val<i>', <i % 3>,
{street: 'Street', zip: <10000 + i>}, [1, 2], {'a': 1}, <10 * i>)`, `UPDATE ks.c SET c = c + <i> WHERE k = <i>`,
`INSERT INTO ks_nts.kv (k, v) VALUES ('k<i>', 0xcafe)` and, on 6.9.26, `INSERT INTO ks.vec (k, e) VALUES (<i>, [<i>, 1.0,
0.5])`. The schema also holds DSE's own keyspaces. `system.local` then gave:

| | 6.8.66 | 6.9.26 |
|---|---|---|
| `schema_version` | `3f0179e5-7392-3511-b750-42d27289ad9a` | `3da32da5-2169-3944-a3b5-3d6fe59047a7` |
| `host_id` | `9d8ea0c7-0469-4272-accb-e13d9576d32b` | `a5f73bff-97c2-471c-8a96-1bf3c568bf67` |
| `tokens` | `-6861081860080457808` | `7474621833036052821` |

`nodetool describecluster` showed the same schema version.

## `killed/<version>/`

What node 1 of a two-node DSE cluster left in its commit log and hints directories when it was killed (`kill -9`, no
drain), for `dse-6.8.66` and `dse-6.9.26`: the `docker.io/datastax/dse-server` image of that release, two nodes on
127.0.0.1 and 127.0.0.2 in one container, `GossipingPropertyFileSnitch` (`dc1`, `rack1`), one token each, hinted handoff
on and 1 MB commit log segments, on 2026-12-05. The schema and the writes, through node 1 with `cqlsh`:

```
CREATE KEYSPACE clh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2};
CREATE TABLE clh.t (k int, c int, v text, l list<int>, PRIMARY KEY (k, c)) WITH ID = 5a1e0000-0000-4000-8000-000000000001
    AND gc_grace_seconds = 2000000000;
CREATE TABLE clh.u (k int PRIMARY KEY, v text) WITH ID = 5a1e0000-0000-4000-8000-000000000002
    AND gc_grace_seconds = 2000000000;
-- at ALL, then nodetool flush on both nodes
INSERT INTO clh.t (k, c, v) VALUES (0, 0, 'both');
-- node 2 killed; at ONE, for k in 1..5:
INSERT INTO clh.t (k, c, v, l) VALUES (<k>, 1, 'v<k>', [<k>, <k>]); INSERT INTO clh.t (k, c, v) VALUES (<k>, 2, 'w<k>');
DELETE FROM clh.t WHERE k = 2 AND c = 1; DELETE FROM clh.t WHERE k = 3;
UPDATE clh.t USING TTL 340000000 SET v = 'ttl' WHERE k = 4 AND c = 1;
INSERT INTO clh.u (k, v) VALUES (1, 'u1'); INSERT INTO clh.u (k, v) VALUES (2, 'u2');
```

then, 30 seconds later, node 1 was killed. `commitlog/` holds node 1's two segments of version 680: the one written
since its start, with DSE's own writes and every write above, and an empty one. `hints/` holds node 1's hints file for
node 2, `<host id of node 2>-<timestamp>-v1.hints` (descriptor version -1, no `.crc32` file, as DSE writes it only
when it closes the file), with the 13 writes to `clh.t` and the 2 to `clh.u` above, and in 6.8.66 hints of DSE's
`system_distributed.nodesync_status`. `clh.t` then held the 8 rows (0, 0), (1, 1), (1, 2), (2, 2), (4, 1), (4, 2),
(5, 1) and (5, 2). The large `gc_grace_seconds` keeps the hints live, and the TTL keeps (4, 1) until 2037.

## `paxos/dse-6.8.65/system-paxos.tsv`

Paxos state DSE 6.8.65 left in `system.paxos`: one row of each kind among the 118 rows tagged with
DSE's messaging version 1024 in `proposal_version` or `most_recent_commit_version` on the first node
of the 6.8.65 cluster, read with `cqlsh` after the node was upgraded to a DataStax 5.0 build. The rows
of a kind differ only in their keys, ballots and values. One line per row, tab separated, blobs in hex
without `0x`, `null` for a column DSE left null; `in_progress_read_ballot`, which DSE does not have, is
left out.

* A row of `lab.lwt` (`id int PRIMARY KEY, v int`, id `a77c0571-b80b-11f1-acb3-9d12a1a4d70a`), one of
  100 ids loaded with `INSERT ... VALUES (<id>, 1) IF NOT EXISTS` then
  `UPDATE ... SET v = 2 WHERE id = <id> IF v = 1`: it holds the commit of the second, `v = 2`, and no
  proposal (DSE nulls the proposal at commit but leaves `proposal_version`).
* Two rows of `bbtest.t` (the collection table above, id `9f201230-b811-11f1-acb3-9d12a1a4d70a`),
  written while the third node already ran the DataStax 5.0 build and stored by the two DSE nodes with
  DSE's version: a committed conditional batch (`UPDATE ... IF` of row `u1` and `INSERT` of row `u3`,
  both with `v = 'cas-<coordinator>'`), and a round that changed nothing: an empty commit of a DSE
  coordinator, then the empty proposal a serial read of the third node leaves (CASSANDRA-12126).

DSE wrote every column with the TTL of the table's `gc_grace_seconds` (864000) and with the timestamp
of its ballot; the file keeps neither, the tests write the rows back that way.

The update bytes carry the maximum timestamp of the update after the table id: the layout of DSE's
WRITES version DSE_68, which this software reads as `MessagingService.VERSION_DSE_68`, as in DSE's
commit log.

## `paxos/dse-6.9.26/`

A `system.paxos` sstable as DSE 6.9.26 left it on disk (`bb-4-bti-*`, the eight components of one trie
`bb` sstable, generation 4) on the first node of the 6.9.26 `dse-lab` cluster (192.168.57.11, host id
`1e7863b1-6b66-4b70-949a-dd3dd4c8ebba`), copied after `nodetool flush system paxos` while every node ran
DSE. 103 rows, all of `lab.lwt` (`id int PRIMARY KEY, v int`, id `1fab9c81-bb0f-11f1-91d0-b3b5fc586fca`
on that cluster):

* ids 0 to 99: the commits of `UPDATE lab.lwt SET v = 2 WHERE id = <id> IF v = 1`, 2026-09-28
  07:35:22-23 UTC;
* ids 9001, 9002 and 9003: the commits of `INSERT INTO lab.lwt (id, v) VALUES (...) IF NOT EXISTS` at
  `QUORUM` through the same node, 2026-10-03 11:32:03 UTC, with `v` = 1, 2 and 3.

Every row has `proposal_version` and `most_recent_commit_version` 1536, the messaging version of DSE
6.9.7 and later; no `proposal` and no `proposal_ballot`; `in_progress_ballot` equal to
`most_recent_commit_at`. The commits are in the layout of DSE's WRITES version DSE_68, as the 6.8.65
rows above. Every cell has the timestamp of its ballot and a TTL of 864000 seconds, so the cells expire
between 2026-10-08 07:35:22 UTC and 2026-10-13 11:32:03 UTC (the local deletion times in `Statistics.db`). `Statistics.db` holds DSE's
incremental NodeSync metadata, which this software skips; `Rows.db` is empty.

## `views/`

Single DSE nodes with materialized views in keyspace `v`, for the tests of views in `DSE_6_8` and `DSE_6_9`. Each node
was the `docker.io/datastax/dse-server` image of its release, started with `CLUSTER_NAME=dse_fixture`, `NUM_TOKENS=1`,
`DC=dc1` and `RACK=rack1` on 2026-12-05, given the CQL files of this directory with `cqlsh -f` (`writes.cql`: a
`-- flush` line was `nodetool flush v`, a `-- sleep <seconds>` line a pause) and drained. Copied: the data directories
of `system_schema` and `v` (snapshots left out, empty table directories not kept, and the `system_schema` tables
`vertices`, `edges`, `triggers`, `functions`, `aggregates` and `indexes` left out, which held only partition
deletions), those of `system.built_views` and `system.view_builds_in_progress`, and `nodes/local` of the metadata
directory.

| Directory | `RELEASE_VERSION` | Schema version | Host id | Token |
|---|---|---|---|---|
| `dse-6.8.66` | `4.0.0.6866` | `b2461fb3-d724-3d98-a7c8-15c87e4d7687` | `9ae52889-3d55-4f58-a712-aeae8a33d43e` | `1340326297122284446` |
| `dse-6.9.26` | `4.0.0.6926` | `72d6cd33-3d0a-3de8-987c-bd8abaf8ec84` | `db38eda1-150c-4dd9-a50d-c857a115c72a` | `1054942250772450058` |

Each node was started with `-Dcassandra.mv.create_legacy_schema=true` and given `schema-legacy.cql`, whose views have
DSE's legacy format (`system_schema.views.version` 0), no hidden columns, and `required_for_liveness` false on every
column; then restarted without the property and given `schema.cql` (and
`schema-69.cql` on 6.9.26), `writes.cql`, the same with `v.lt`, `writes-other.cql` (and `writes-69.cql` on 6.9.26),
`ddl-after.cql`, `writes-after.cql` and `schema-built.cql`, whose views DSE built from the written base tables. The
views of `schema.cql` and `schema-built.cql` have DSE 6.7's format (version 1) with their hidden columns in
`system_schema.hidden_columns`; `rt1`, `rlt` and their views, the twins of `t1`, `lt` and theirs, were left empty. DSE
failed, with a `NullPointerException` in its view update generator, the five writes of `writes.cql` to `v.t1` that move
or delete a row of `t1_two`, whose primary key has the regular base columns `v` and `a`, while `a` is null (`v.lt`, whose
views are legacy, has them): `SET v = 2 WHERE k = 10`, `DELETE v ... WHERE k = 12`, `DELETE ... WHERE k = 14`,
`DELETE ... WHERE k = 6` and `SET v = 7 WHERE k = 15`. It also refused `ALTER TABLE v.tadd ADD st int static` with an
`AssertionError` ("Expect view v.tadd_all to be new but got legacy schema"), so `tadd` has no `st` and the update of
`st` in `writes-after.cql` failed. Last, a keyspace `vb` got a view whose build was stopped with `nodetool stop
VIEW_BUILD` (it had rows in `system.view_builds_in_progress` and none in `system.built_views`), and was dropped.

`dse-6.8.66-rows.txt`, `dse-6.9.26-rows.txt`: what `cqlsh` printed for `SELECT * FROM v.<view>` of the views the tests
read, on the `dse-*` node after the last of these CQL files and before the drain.

## `views-filtered/`

Single DSE nodes with legacy materialized views that filter on columns outside their primary key, in keyspace `v`, for
the tests of such views in the DSE modes. Each DSE 6 node was the `docker.io/datastax/dse-server` image of its release,
started with `-Dcassandra.mv.create_legacy_schema=true`, `CLUSTER_NAME=dse_fixture`, `NUM_TOKENS=1`, `DC=dc1` and
`RACK=rack1` on 2026-12-07, given `schema.cql` and then `writes.cql` with `cqlsh -f` (a `-- flush` line was `nodetool
flush v`, a `-- sleep <seconds>` line a pause), and drained. Every view of the DSE 6 nodes has DSE's legacy format
(`system_schema.views.version` 0), the only one DSE 5.1 has. `rf` and its views, the twins of `f` and its views, were
left empty. Copied as for `views/`.

| Directory | `RELEASE_VERSION` | Schema version | Host id | Token |
|---|---|---|---|---|
| `dse-6.8.66` | `4.0.0.6866` | `c391bbdd-978a-3356-a3c4-e69d672d0f73` | `9f1a750a-2937-4854-a25d-c25c388b6703` | `1198511599491486965` |
| `dse-6.9.26` | `4.0.0.6926` | `c167a0ab-4341-3d86-abf2-e69c4f9fde12` | `7dc38e3d-ea86-4fb4-b639-d65c968ac721` | `1521647563984483274` |
| `dse-5.1.51` | `3.11.3.5151` | `332864a9-3ea8-3653-ae52-c8251b0b2f1b` | `f3741f0d-1c78-479b-8b4c-f9f76ae4eb4b` | `-9000000000000000000` |

`dse-5.1.51` was set up as the DSE 5.1.51 nodes below are, started with
`-Dcassandra.mv.allow_filtering_nonkey_columns_unsafe=true`, which DSE 5.1 needs to create such views, and given the
same files. Copied as for `views/`, with `system.local` and `system.peers` instead of `nodes`.

`dse-6.8.66-rows.txt`, `dse-6.9.26-rows.txt`, `dse-5.1.51-rows.txt`: what `cqlsh` printed for `SELECT * FROM v.<view>`
of the views of `f`, on the `dse-*` node after `writes.cql` and before the drain. DSE 5.1.51 gave the rows DSE 6.8.66 gave.

## `repair/<version>/`

Merkle trees and the sstables they were built from, for `DseModeValidatorTest`: one node of the public
`datastax/dse-server` image of 6.8.66 (127.0.0.1, Murmur3, `initial_token`
-9000000000000000000), written with `repair/data.cql`. It has two flushes and leaves the last statements
in the memtable for the validation to flush. Each table directory (`t`, `d`, `p`, `e`, `n`) holds the
node's sstables of keyspace `g`. `trees/validation-<n>.hex` is the payload of a VALIDATION_COMPLETE message
the node sent for one table, without the repair type byte: the `RepairJobDesc`, the success flag and the
trees, in hex. The node sent it to a test peer that, at messaging version 12, prepared a full repair session
and asked it to validate the whole ring, `(-9000000000000000000, -9000000000000000000]`, at `nowInSec`
1796571787.

## DSE 5.1.51 (`*/dse-5.1.51*`)

The `docker.io/datastax/dse-server:5.1.51` image, nodes started in the container with `bin/dse cassandra` on
127.0.0.1 (and 127.0.0.2), cluster `dse_fixture`, `GossipingPropertyFileSnitch` (`dc1`, `rack1`), one token each, on
2026-12-07, Thrift off. DSE 5.1 keeps node metadata in `system.local` and `system.peers`, and writes big `me` sstables,
commit log segments of version 6 and hints files of version 1.

`node/dse-5.1.51/`: a single node (token `-9000000000000000000`, host id `a3857277-1d1c-41d5-9aa3-8aa06159c1a1`) with
DSE's internal authentication and authorization on, given the statements below, then `schema-legacy.cql` of `views/`
and `writes.cql` of `views/` with `v.t1` replaced by `v.lt` (`-- flush` and `-- sleep` as there), as `cassandra`;
then `nodetool flush` and `nodetool drain`. `system.local` gave the schema version
`c316bafa-02ec-375c-ad58-849458c03c6c`, which `nodetool describecluster` showed too. Copied: the data directories
of `system_schema`, `system_auth`, `ks`, `ks_nts` and `v`, and those of `system.local`, `system.peers` (empty: the
node had no peer), `system.built_views`, `system.views_builds_in_progress` and `system."IndexInfo"` (backups left
out).

```
CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE KEYSPACE ks_nts WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};
CREATE TYPE ks.addr (street text, zip int);
CREATE TABLE ks.t (id int, ck text, v text, n int, u frozen<addr>, l list<int>, m map<text, int>, s int static,
    gone text, PRIMARY KEY (id, ck)) WITH comment = 'fixture';
ALTER TABLE ks.t DROP gone;
CREATE INDEX t_n ON ks.t (n);
CREATE TABLE ks.c (k int PRIMARY KEY, c counter);
CREATE TABLE ks_nts.kv (k text PRIMARY KEY, v blob) WITH compaction = {'class': 'LeveledCompactionStrategy'}
    AND gc_grace_seconds = 3600;
CREATE TABLE ks.me (k int, c int, v text, st set<int>, m map<int, text>, u frozen<addr>, s int static,
    PRIMARY KEY (k, c)) WITH ID = 5a1e0000-0000-4000-8000-000000000051;
CREATE ROLE app WITH PASSWORD = 'app' AND LOGIN = true;
CREATE ROLE ops WITH LOGIN = false;
GRANT ops TO app;
GRANT SELECT ON ks.t TO app;
GRANT MODIFY ON KEYSPACE ks_nts TO app;
GRANT ALTER ON ROLE ops TO app;
GRANT EXECUTE ON ALL FUNCTIONS IN KEYSPACE ks TO ops;
GRANT PROXY.LOGIN ON ROLE ops TO app;
GRANT EXECUTE ON INTERNAL SCHEME TO app;
```

then, for i in 1..20, the writes of `node/<version>/` to `ks.t`, `ks.c` and `ks_nts.kv`, and `INSERT INTO ks.me (k, s)
VALUES (<i>, <7 * i>) USING TIMESTAMP <1000 + i>` and, for c in 1..50, `INSERT INTO ks.me (k, c, v, st, m, u) VALUES
(<i>, <c>, 'value <i> <c>', {<c>, <c + 1>}, {<c>: 'm<c>'}, {street: 'S<c>', zip: <c>}) USING TIMESTAMP
<100000 + 100 * i + c>`. DSE gave the creator `cassandra` `PROXY.EXECUTE` and `PROXY.LOGIN` on the roles it created, and
`system_auth.role_permissions` holds `app`'s grant on `authentication_schemes/INTERNAL`.

`killed/dse-5.1.51/`: as `killed/<version>/` with two DSE 5.1.51 nodes in one container and 1 MB commit log segments
(host ids `b4032b4b-60a9-46a2-91a2-159f361f2671` and `9c6abae5-73a4-463e-9527-6edc2d45ba7f`). The two segments of
version 6 are cut after their last written byte and 8 zero bytes (DSE preallocates them to 1 MB of zeros).

`node/dse-5.1.51-features/`: a single node of cluster `Test Cluster` (token `0`, host id
`256e6bfb-c5fb-441d-91dd-9bf22f8ca27b`, Thrift on, DSEFS on) started with `-k -g` (Analytics and Graph), given a classic
graph `g1` (two vertices and an edge), a Spark SQL table `feat.t1`, a DSEFS file and the CFS file `cfs:///feat/hosts`
(`/etc/hosts` of the container, written with `dse hadoop fs -put`), then restarted with every feature off (workload
`Cassandra`, DSEFS and Thrift off) and drained. `system.local` gave the schema version
`734fb5a2-7e7a-393c-95e6-ba9d328b9989`. Copied: the data directories of `system_schema`, `cfs` and `cfs_archive`,
with their `sblocks` tables on DSE's `CFSCompactionStrategy` as DSE created them, and those of `system.local` (its
`me-28` holds the workloads `Analytics`, `Cassandra` and `Graph` and the graph flag on, `me-29` and `me-30` the workload
`Cassandra` after the restart), `system.peers` (empty) and `system."IndexInfo"` (backups left out). The other keyspaces
of the schema, among them `g1`, `g1_system`, `g1_pvt`, `dsefs`, `HiveMetaStore` and `spark_system`, have no data here.

From HCD-608's DSE 5.1.51 fixtures, taken on a three-node cluster (cluster `Test Cluster`, `DseSimpleSnitch`,
broadcast addresses 127.0.51.11-13) through a relay that recorded every byte of the storage-port connections:
`handshake/dse-5.1.51.txt`, the handshake of two connections at the restart of node 3 (`msg1` the pre-4.0 first
message at version 11, `msg2` the answer 11, `msg3` the version 11 and the connecting node's address, `message1` the
first message, a `GOSSIP_DIGEST_SYN`); `messages/dse-5.1.51/gossip-digest-ack.txt`, the `GOSSIP_DIGEST_ACK` node 1
sent to node 3 then, with the states of the three nodes (one line per message: name, verb, sender, receiver, hex).
Lines starting with `#` were written by the extraction.
