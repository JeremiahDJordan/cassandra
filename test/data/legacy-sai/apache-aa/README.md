# SAI indexes written by Apache Cassandra 5.0

SSTables (format `nb`/big) and their SAI files (`SAI+aa+...`, Apache's on-disk version "aa") written by Apache
Cassandra's `cassandra-5.0` branch at fb7f1b7aee (`blobs`: by its `cassandra-6.0` branch, see below), for the tests of
`org.apache.cassandra.index.sai.disk.apache` and `org.apache.cassandra.index.sai.disk.format.ApacheSAIFilesTest`.

| Directory  | Schema (keyspace omitted) | Indexes |
|------------|---------------------------|---------|
| `skinny`   | `(pk int PRIMARY KEY, s text, n int, v vector<float, 3>)` | `skinny_s`, `skinny_n`, `skinny_v` |
| `wide`     | `(pk int, ck int, st int static, s text, n bigint, PRIMARY KEY (pk, ck))` | `wide_s`, `wide_n`, `wide_st` |
| `types`    | `(pk int PRIMARY KEY, i int, bi bigint, si smallint, ti tinyint, f float, d double, dec decimal, vi varint, dt date, tm time, ts timestamp, u uuid, tu timeuuid, ip inet, b boolean, t text, a ascii)` | `types_<column>` for every column; several segments in the first sstable; nulls, empty strings, deleted and expired rows |
| `descs`    | `(pk int, cb bigint, ci inet, cv varint, cd decimal, cn int, ct text, v int, PRIMARY KEY (pk, cb, ci, cv, cd, cn, ct)) WITH CLUSTERING ORDER BY (cb DESC, ci DESC, cv DESC, cd DESC, cn DESC, ct DESC)` | `descs_<column>`; several segments in the first sstable |
| `analyzed` | `(pk int PRIMARY KEY, t_ci text, t_norm text, t_ascii text, t_all text, a_ci ascii)` | `case_sensitive: false`, `normalize: true`, `ascii: true`, all three, and `case_sensitive: false` on ascii |
| `colls`    | `(pk int PRIMARY KEY, l list<int>, st set<text>, m map<text, int>, fm frozen<map<text, int>>, fl frozen<list<text>>)` | values of `l` and `st`, keys, values and entries of `m`, full `fm` and `fl` |
| `statics`  | `(pk1 int, pk2 text, ck int, st text static, sti int static, v int, PRIMARY KEY ((pk1, pk2), ck))` | every column; some partitions only have a static row |
| `vectors`  | `(pk int PRIMARY KEY, v vector<float, 8>, cat int)` | `vectors_v` (with product quantization; two segments in the first sstable), `vectors_cat` |
| `tombs`    | `(pk int, ck int, s text, n int, st set<text>, v int, PRIMARY KEY (pk, ck))` | `tombs_s`, `tombs_n`, `tombs_st`; the second sstable has row, range, partition, cell and collection deletions, expired cells and updates of rows of the first one |
| `vectors2` | `(pk int PRIMARY KEY, ve vector<float, 8>, vd vector<float, 8>)` | `vectors2_ve` (EUCLIDEAN), `vectors2_vd` (DOT_PRODUCT), with product quantization, on vectors not of unit length; vectors deleted and replaced in the memtables before the flushes |
| `mismatch` | `(pk int PRIMARY KEY, s text, v int, x text)` | `mismatch_s`; the first row (by token) only has a deleted `s`, so the row ids of Apache's index are one less than those of an index built here |
| `negative` | `(pk int PRIMARY KEY, st set<text>, v int)` | `negative_st`; the second sstable deletes the set of pk 1 (whose row stays alive) |
| `dot`      | `(pk int PRIMARY KEY, v vector<float, 8>)` | `dot_v` (DOT_PRODUCT, with product quantization), 4000 gaussian vectors, the first 200 of them scaled by 10 |
| `varints`  | `(pk int PRIMARY KEY, vi varint, v int)` | `varints_vi`; varints written with redundant sign bytes (`blobAsVarint(0x0001)`, `blobAsVarint(0x0000ff)`, `blobAsVarint(0xffff)`), which Apache indexes as written |
| `collisions-skinny`, `collisions-skinny-spread` | `(pk blob PRIMARY KEY, a int, b int)` | `collisions_skinny_a`, `collisions_skinny_b`; three groups of six partition keys that share a token (Murmur3 collisions) and keys of other tokens between the groups: in one sstable, or spread over six with one key of each group in each |
| `collisions-wide`, `collisions-wide-spread` | `(pk blob, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))` | `collisions_wide_s`, `collisions_wide_a`, `collisions_wide_b`; the keys of `collisions-skinny`, laid out the same way |
| `blobs`    | `(pk int PRIMARY KEY, b blob, v int)` | `blobs_b`; three rows of each value, among them an empty blob and values with zero bytes, and a row without a value. Written by Apache Cassandra's `cassandra-6.0` branch at 243566b968a (format `pa`/big), as Apache 5.0 has no indexes on blob columns |
| `frozen-elements` | `(pk int, pl frozen<list<int>>, ck frozen<set<bigint>>, li frozen<list<int>>, sv frozen<set<varint>>, ld frozen<list<decimal>>, si frozen<set<inet>>, lu frozen<list<uuid>>, lt frozen<list<text>>, m frozen<map<int, text>>, fl frozen<list<int>>, v int, PRIMARY KEY ((pk, pl), ck)) WITH CLUSTERING ORDER BY (ck DESC)` | `fe_<column>`: values of the lists and sets, keys (`fe_mk`), values (`fe_mv`) and entries (`fe_me`) of `m`, full `fl` (CASSANDRA-18492). Apache writes all of them as terms dictionaries. Written by Apache Cassandra's `cassandra-6.0` branch at 243566b968a (format `pa`/big), as Apache 5.0 has no such indexes |
| `frozen-ranges` | `(pk int PRIMARY KEY, fl frozen<list<int>>, t frozen<tuple<int, int>>, s set<frozen<tuple<int, int>>>)` | `frozen_ranges_fl` (full), `frozen_ranges_t`, `frozen_ranges_s` (values); two sstables, each with the values `-1` and `1`, so that each index's min and max terms, which Apache Cassandra 6.0 orders by type, are in the opposite order by bytes. Written by Apache Cassandra's `cassandra-6.0` branch at 243566b968a (format `pa`/big) |

The several segments come from lowering `V1OnDiskFormat.SEGMENT_BUILD_MEMORY_LIMITER` while building the indexes of an
existing sstable.

The `generator` directory has the source of the tests that wrote them, at the same version:
- `GenerateApacheSAIDataTest`: `skinny` and `wide`;
- `GenerateApacheSAIDataDeletionsTest`: `tombs` and `vectors2`;
- `GenerateApacheSAIDataMismatchTest`: `mismatch`, and `GenerateApacheSAIDataNegativeDotTest`: `negative` and `dot`
  (both into `/tmp/apache-sai-gen/data/<name>`);
- `GenerateApacheSAIDataVarintsTest`: `varints`;
- `GenerateApacheSAITokenCollisionDataTest`: the `collisions-*` directories (the `-spread` sstables, then the one that
  compacts them);
- `GenerateApacheSAIDataBlobsTest`: `blobs`, with Apache Cassandra 6.0;
- `GenerateApacheSAIDataFrozenElementsTest`: `frozen-elements`, with Apache Cassandra 6.0;
- `GenerateApacheSAIDataFrozenRangesTest`: `frozen-ranges`, with Apache Cassandra 6.0;
- `GenerateApacheSAIDataExtendedTest`: the others.

To regenerate, copy them to `test/unit/org/apache/cassandra/index/sai/` of an Apache Cassandra 5.0 checkout (with the
`.java` extension), build it with `ant jar build-test`, list the test in a file and run
`ant testclasslist -Dtest.classlistfile=<file> -Dtest.classlistprefix=unit -Dtest.jvm.args="-Dsai.out=<dir>"`.
`GenerateApacheSAIDataVarintsTest` ignores `-Dsai.out`: it writes under the directory of its `DIR` constant
(`/tmp/apache-varint-gen/`), which must have an `out` subdirectory before the run. It puts the sstable in
`<DIR>/apache-gen/varints`, committed here as `varints`, and what Apache returns for its queries in
`<DIR>/out/apachefixture-apache-5.0.txt`, committed as
`generator/GenerateApacheSAIDataVarintsTest.apache-5.0-results.txt` (the "index" column; the "ALLOW FILTERING on v" one
isn't an independent check, since Apache still uses the `vi` index for those queries).
`GenerateApacheSAIDataBlobsTest` runs the same way on an Apache Cassandra 6.0 checkout, with `/tmp/apache-blob-gen/`
as its directory: the sstable goes to `<DIR>/apache-gen/blobs`, and what Apache returns for equality queries to
`<DIR>/out/apachefixture-apache-6.0.txt`, committed as `generator/GenerateApacheSAIDataBlobsTest.apache-6.0-results.txt`.
`GenerateApacheSAIDataFrozenElementsTest` runs the same way on an Apache Cassandra 6.0 checkout, with `-Dsai.out=<dir>`
(an `out` subdirectory must exist): the sstable goes to `<dir>/apache-gen/frozen-elements`, and what Apache returns for
its queries to `<dir>/out/apachefixture-apache-6.0.txt`, committed as
`generator/GenerateApacheSAIDataFrozenElementsTest.apache-6.0-results.txt`.
`GenerateApacheSAIDataFrozenRangesTest` also runs on an Apache Cassandra 6.0 checkout, with `-Dsai.out=<dir>`: the
sstables go to `<dir>/apache-gen/frozen-ranges`.
