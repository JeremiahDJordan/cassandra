/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.cql;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.v1.SSTableIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.V10SegmentSources;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_LITERAL_PREFIX_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares compactions that copy terms from the format JA segments they read with indexes rebuilt from the compacted sstables.
 */
public class FormatJASegmentMergeTest extends SAITester
{
    protected static final String NO_COMPACTION = "compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}";
    protected static final String SAI = " USING 'sai'";
    protected static final String ANALYZED = SAI + " WITH OPTIONS = {'index_analyzer': 'standard'}";
    private static final String[] WORDS = { "red", "shoe", "blue", "sand", "tree", "stone", "river" };

    private static final String[] QUERIES =
    {
        "SELECT pk, ck FROM %s WHERE label = 'label-3'",
        "SELECT pk, ck FROM %s WHERE label > 'label-1' AND label <= 'label-4'",
        "SELECT pk, ck FROM %s WHERE label LIKE '%%el-2%%'",
        "SELECT pk, ck FROM %s WHERE label IS NULL",
        "SELECT pk, ck FROM %s WHERE body IS NOT NULL",
        "SELECT pk, ck FROM %s WHERE body : 'red' AND body : 'shoe'",
        "SELECT pk, ck FROM %s WHERE NOT (body : 'red')",
        "SELECT pk, ck FROM %s WHERE tags = {'tag-1', 'tag-2'}",
        "SELECT pk, ck FROM %s WHERE elements CONTAINS 'element-1'",
        "SELECT pk, ck FROM %s WHERE counts CONTAINS KEY 'k1'",
        "SELECT pk, ck FROM %s WHERE counts['k2'] = 3",
        "SELECT pk, ck FROM %s WHERE items CONTAINS 'item-2'",
        "SELECT pk, ck FROM %s WHERE votes >= 3",
        "SELECT COUNT(*) FROM %s WHERE label = 'label-2'",
        "SELECT COUNT(*) FROM %s WHERE body : 'blue'",
        "SELECT pk, ck, label FROM %s ORDER BY label ASC LIMIT 1000",
        "SELECT pk, ck, label FROM %s ORDER BY label DESC LIMIT 1000",
        "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'red' LIMIT 1000",
        "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'stone river' LIMIT 1000",
        "SELECT pk, ck, score() FROM %s WHERE label > 'label-1' ORDER BY body BM25 OF 'sand' LIMIT 5",
    };

    @FunctionalInterface
    private interface Writes
    {
        void run() throws Throwable;
    }

    private StorageCompatibilityMode savedMode;
    private SSTableFormat<?, ?> savedFormat;
    private WithProperties properties;
    /** Counts the values that index builds analyze. */
    private Injections.Counter analyzed;

    @Before
    public void setUp() throws Throwable
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        properties = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, true);
        analyzed = Injections.newCounter("analyzed_values")
                             .add(InvokePointBuilder.newInvokePoint().onClass(SegmentBuilder.class).onMethod("analyzeAndAdd"))
                             .build();
        Injections.inject(analyzed);
    }

    @After
    public void tearDown()
    {
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        properties.close();
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        ChunksInUse.assertNone();
    }

    private static String shards(int count)
    {
        return "compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': " + count + ", 'min_sstable_size': '0B', 'enabled': false}";
    }

    protected SSTableFormat<?, ?> otherFormat()
    {
        return TrieTableFormat.getInstance();
    }

    protected Path backingPath(File file)
    {
        return file.toPath();
    }

    /**
     * Compacts a table and compares the indexes it writes with those rebuilt from the compacted sstables.
     *
     * @return the number of values that the compaction analyzed
     */
    private long assertSameIndexes(String options, String columns, String[] indexes, String[] queries, Writes writes) throws Throwable
    {
        return assertSameIndexes(options, columns, indexes, queries, writes, () -> {});
    }

    private long assertSameIndexes(String options, String columns, String[] indexes, String[] queries, Writes writes, Writes afterCompact) throws Throwable
    {
        createTable("CREATE TABLE %s (" + columns + ") WITH " + options);
        for (int i = 0; i < indexes.length; i++)
            createIndex("CREATE INDEX i" + i + '_' + currentTable() + " ON %s " + indexes[i]);

        writes.run();
        flush();
        long count = compactTable();
        afterCompact.run();

        List<Object[][]> results = new ArrayList<>();
        for (String query : queries)
            results.add(getRows(execute(query)));
        Map<String, byte[]> files = indexFileContents();

        rebuildTableIndexes();

        for (int i = 0; i < queries.length; i++)
            assertThat(results.get(i)).as(queries[i]).isDeepEqualTo(getRows(execute(queries[i])));
        Map<String, byte[]> rebuilt = indexFileContents();
        assertThat(files.keySet()).isEqualTo(rebuilt.keySet());
        for (Map.Entry<String, byte[]> file : files.entrySet())
            assertThat(Arrays.equals(file.getValue(), rebuilt.get(file.getKey()))).as(file.getKey()).isTrue();
        return count;
    }

    private long assertSameIndexes(String options, Writes writes) throws Throwable
    {
        return assertSameIndexes(options,
                                 "pk int, ck int, label text, body text, tags frozen<set<text>>, votes int, elements set<text>, " +
                                 "items list<text>, counts map<text, int>, PRIMARY KEY (pk, ck)",
                                 new String[]{ "(label)" + SAI, "(body)" + ANALYZED, "(FULL(tags))" + SAI, "(votes)" + SAI,
                                               "(elements)" + SAI, "(items)" + SAI, "(KEYS(counts))" + SAI, "(ENTRIES(counts))" + SAI },
                                 QUERIES,
                                 writes);
    }

    private long assertSameBodyIndexes(Writes writes) throws Throwable
    {
        return assertSameIndexes(NO_COMPACTION,
                                 "pk int, ck int, body text, votes int, PRIMARY KEY (pk, ck)",
                                 new String[]{ "(body)" + ANALYZED },
                                 new String[]{ "SELECT pk, ck FROM %s WHERE body : 'red'",
                                               "SELECT pk, ck FROM %s WHERE body : 'blue'",
                                               "SELECT pk, ck FROM %s WHERE body IS NOT NULL",
                                               "SELECT pk, ck, score() FROM %s ORDER BY body BM25 OF 'red' LIMIT 100" },
                                 writes);
    }

    protected long compactTable()
    {
        long before = analyzed.get();
        FormatJAParityTest.compactWithMode(this, savedMode);
        return analyzed.get() - before;
    }

    private Map<String, byte[]> indexFileContents() throws Throwable
    {
        Map<String, byte[]> contents = new TreeMap<>();
        for (IndexContext context : getIndexContexts(KEYSPACE, currentTable()))
        {
            String index = context.getIndexName().substring(0, context.getIndexName().indexOf('_'));
            List<SSTableIndex> sstables = new ArrayList<>(context.getView().getIndexes());
            sstables.sort(Comparator.comparing(i -> i.getSSTable().getFirst()));
            for (SSTableIndex sstable : sstables)
            {
                for (IndexComponent.ForRead component : sstable.usedPerIndexComponents().all())
                {
                    if (component.isCompletionMarker())
                        continue;
                    try (IndexInput input = component.openInput())
                    {
                        byte[] bytes = new byte[Math.toIntExact(input.length())];
                        input.readBytes(bytes, 0, bytes.length);
                        contents.put(index + ' ' + sstable.getSSTable().getFirst() + ' ' + component.componentType(), bytes);
                    }
                }
            }
        }
        return contents;
    }

    private static String body(Random random)
    {
        StringBuilder body = new StringBuilder();
        for (int i = 1 + random.nextInt(20); i > 0; i--)
            body.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
        return body.append("unique").append(random.nextInt(1000)).toString();
    }

    private void writeRandomRows(long seed, int sstables) throws Throwable
    {
        Random random = new Random(seed);
        for (int s = 0; s < sstables; s++)
        {
            for (int i = 0; i < 150; i++)
            {
                int pk = random.nextInt(12);
                int ck = random.nextInt(25);
                switch (random.nextInt(14))
                {
                    case 0:
                        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                        break;
                    case 1:
                        execute("DELETE FROM %s WHERE pk = ? AND ck > ? AND ck < ?", pk, ck, ck + 3);
                        break;
                    case 2:
                        execute("DELETE body, label FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                        break;
                    case 3:
                        execute("UPDATE %s SET votes = ? WHERE pk = ? AND ck = ?", random.nextInt(6), pk, ck);
                        break;
                    case 4:
                        execute("UPDATE %s SET label = ? WHERE pk = ? AND ck = ?", "label-" + random.nextInt(6), pk, ck);
                        break;
                    case 5:
                        execute("UPDATE %s SET elements = elements + ?, items = items + ? WHERE pk = ? AND ck = ?",
                                set("element-" + random.nextInt(4)), list("item-" + random.nextInt(4)), pk, ck);
                        break;
                    case 6:
                        execute("DELETE elements['element-1'], counts['k1'] FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                        break;
                    case 7:
                        execute("UPDATE %s SET body = ? WHERE pk = ? AND ck = ?", random.nextBoolean() ? "" : "...", pk, ck);
                        break;
                    default:
                        execute("INSERT INTO %s (pk, ck, label, body, tags, votes, elements, items, counts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                pk, ck, "label-" + random.nextInt(6), body(random),
                                set("tag-1", "tag-" + random.nextInt(4)), random.nextInt(6),
                                set("element-" + random.nextInt(4), "element-" + random.nextInt(4)),
                                list("item-" + random.nextInt(4)), map("k1", 1, "k2", random.nextInt(5)));
                }
            }
            if (random.nextInt(3) == 0)
                execute("DELETE FROM %s WHERE pk = ?", random.nextInt(12));
            flush();
        }
    }

    @Test
    public void testRandomWrites() throws Throwable
    {
        for (long seed = 0; seed < 6; seed++)
        {
            long current = seed;
            DatabaseDescriptor.setSelectedSSTableFormat(seed % 2 == 0 ? savedFormat : otherFormat());
            assertSameIndexes(NO_COMPACTION, () -> writeRandomRows(current, 4));
        }
    }

    @Test
    public void testSeveralSegmentsAndOutputs() throws Throwable
    {
        for (long seed = 10; seed < 14; seed++)
        {
            long current = seed;
            DatabaseDescriptor.setSelectedSSTableFormat(seed < 12 ? savedFormat : otherFormat());
            assertSameIndexes(shards(4), () -> {
                writeRandomRows(current, 3);
                SegmentBuilder.updateLastValidSegmentRowId(17L);
                compactTable();
                assertThat(getIndexContexts(KEYSPACE, currentTable()).iterator().next().getView().getIndexes()).anyMatch(i -> i.getSegments().size() > 1);
                writeRandomRows(current + 100, 2);
                SegmentBuilder.updateLastValidSegmentRowId(current % 2 == 0 ? 23L : -1L);
            });
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSizeGreaterThan(1);
        }
    }

    @Test
    public void testManyRows() throws Throwable
    {
        long count = assertSameIndexes(NO_COMPACTION,
                                       "k int PRIMARY KEY, label text, body text",
                                       new String[]{ "(label)" + SAI, "(body)" + ANALYZED },
                                       new String[]{ "SELECT k FROM %s WHERE label > 'label-1' AND label < 'label-15'",
                                                     "SELECT k FROM %s WHERE body : 'red' AND body : 'stone'",
                                                     "SELECT k, score() FROM %s ORDER BY body BM25 OF 'red stone' LIMIT 20" },
                                       () -> {
                                           Random random = new Random(5);
                                           for (int i = 0; i < 6000; i++)
                                           {
                                               execute("INSERT INTO %s (k, label, body) VALUES (?, ?, ?)", i, "label-" + i, body(random));
                                               if (i % 2000 == 1999)
                                                   flush();
                                           }
                                       });
        assertThat(count).isZero();
    }

    @Test
    public void testManySmallOutputs() throws Throwable
    {
        long count = assertSameIndexes(shards(64),
                                       "k int PRIMARY KEY, label text",
                                       new String[]{ "(label)" + SAI },
                                       new String[]{ "SELECT k FROM %s WHERE label > 'label-1' AND label < 'label-15'" },
                                       () -> {
                                           for (int i = 0; i < 200; i++)
                                           {
                                               execute("INSERT INTO %s (k, label) VALUES (?, ?)", i, "label-" + i);
                                               if (i % 100 == 99)
                                                   flush();
                                           }
                                           // most rows have no label
                                           for (int i = 200; i < 5000; i++)
                                               execute("INSERT INTO %s (k) VALUES (?)", i);
                                       });
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSizeGreaterThan(50);
        // each output would have to read all terms of the inputs
        assertThat(count).isEqualTo(200);
    }

    @Test
    public void testWidePartition() throws Throwable
    {
        long count = assertSameIndexes(shards(4),
                                       "pk int, ck int, body text, PRIMARY KEY (pk, ck)",
                                       new String[]{ "(body)" + ANALYZED },
                                       new String[]{ "SELECT ck, score() FROM %s ORDER BY body BM25 OF 'red' LIMIT 20" },
                                       () -> {
                                           Random random = new Random(3);
                                           for (int i = 0; i < 100; i++)
                                           {
                                               execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, ?)", i, body(random));
                                               if (i == 50)
                                                   flush();
                                           }
                                       });
        assertThat(count).isZero();
    }

    @Test
    public void testOnlyOverwrittenValuesAreAnalyzed() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            for (int i = 0; i < 20; i++)
                execute("INSERT INTO %s (pk, ck, body, votes) VALUES (1, ?, 'red shoe', 1)", i);
            flush();
            // the sstable has no body
            for (int i = 0; i < 5; i++)
                execute("UPDATE %s SET votes = 2 WHERE pk = 1 AND ck = ?", i);
            flush();
            // rows with and without a body
            execute("UPDATE %s SET body = 'blue shoe' WHERE pk = 1 AND ck = 7");
            execute("UPDATE %s SET votes = 3 WHERE pk = 1 AND ck = 8");
        });
        assertThat(count).isEqualTo(1);
    }

    @Test
    public void testDeletedAndExpiredValues() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            for (int i = 0; i < 20; i++)
                execute("INSERT INTO %s (pk, ck, body) VALUES (?, ?, 'red shoe') USING TIMESTAMP 10", i / 10, i);
            execute("INSERT INTO %s (pk, ck, body) VALUES (5, 5, 'red tree') USING TTL 1 AND TIMESTAMP 10");
            execute("INSERT INTO %s (pk, ck, body) VALUES (6, 6, 'red tree') USING TIMESTAMP 10");
            flush();
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck >= 2 AND ck <= 4");
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 6");
            execute("DELETE body FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 7");
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 1");
            execute("INSERT INTO %s (pk, ck, body) VALUES (6, 6, 'blue tree') USING TTL 1 AND TIMESTAMP 20");
            flush();
            // so that the compactions purge what is deleted or expired
            alterTable("ALTER TABLE %s WITH gc_grace_seconds = 0");
            sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);
        });
        assertThat(count).isZero();
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE body : 'red'"), row(0), row(1), row(5), row(8), row(9));
    }

    @Test
    public void testNewerValueWithoutTerms() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            for (int i = 0; i < 3; i++)
                execute("INSERT INTO %s (pk, ck, body) VALUES (1, ?, 'red shoe')", i);
            flush();
            // the index of this sstable has no terms
            execute("UPDATE %s SET body = '...' WHERE pk = 1 AND ck = 1");
            flush();
            execute("UPDATE %s SET body = '...' WHERE pk = 1 AND ck = 2");
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 3, 'blue')");
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 4, '...')");
        });
        assertThat(count).isEqualTo(3);
        assertRows(execute("SELECT ck FROM %s WHERE body : 'red'"), row(0));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE body IS NOT NULL"), row(0), row(1), row(2), row(3), row(4));
    }

    @Test
    public void testLastRowWithoutTerms() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 1, 'red shoe')");
            flush();
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 2, '...')");
            flush();
            // the document lengths that this writes end at the first row
            compactTable();
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 3, 'blue')");
        });
        assertThat(count).isEqualTo(1);
        assertRows(execute("SELECT ck FROM %s WHERE body : 'red'"), row(1));
    }

    @Test
    public void testRaisedTermSizeLimit() throws Throwable
    {
        String warn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        String fail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
        String label = "x".repeat(2000);
        try (WithProperties unchecked = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            assertSameIndexes(NO_COMPACTION,
                              "pk int PRIMARY KEY, label text, body text",
                              new String[]{ "(label)" + SAI, "(body)" + ANALYZED },
                              new String[]{ "SELECT pk FROM %s WHERE label > 'a'" },
                              () -> {
                                  Guardrails.instance.setSaiStringTermSizeThreshold(null, "128B");
                                  executeInternal("INSERT INTO %s (pk, label, body) VALUES (1, ?, 'red')", label);
                                  executeInternal("INSERT INTO %s (pk, label, body) VALUES (2, 'b', 'red')");
                                  flush();
                                  Guardrails.instance.setSaiStringTermSizeThreshold(null, "8KiB");
                                  executeInternal("INSERT INTO %s (pk, label, body) VALUES (3, 'c', 'red')");
                              });
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE label > 'a'"), row(1), row(2), row(3));
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(warn, fail);
        }
    }

    @Test
    public void testAllRowsAreDeleted() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            execute("INSERT INTO %s (pk, ck, body, votes) VALUES (1, 1, 'red shoe', 1)");
            execute("INSERT INTO %s (pk, ck, votes) VALUES (1, 2, 1)");
            flush();
            execute("DELETE body FROM %s WHERE pk = 1 AND ck = 1");
        });
        assertThat(count).isZero();
        assertRows(execute("SELECT ck FROM %s WHERE body : 'red'"));
    }

    @Test
    public void testOversizedTerms() throws Throwable
    {
        String longWord = "x".repeat(9000);
        String longValue = "red " + (body(new Random(1)) + ' ').repeat(200);
        try (WithProperties unchecked = new WithProperties().set(SAI_VALIDATE_MAX_TERM_SIZE_AT_COORDINATOR, false))
        {
            assertSameIndexes(NO_COMPACTION,
                              "pk int PRIMARY KEY, label text, body text",
                              new String[]{ "(label)" + SAI, "(body)" + ANALYZED },
                              new String[]{ "SELECT pk FROM %s WHERE body : 'red'",
                                            "SELECT pk FROM %s WHERE label > 'a'",
                                            "SELECT pk FROM %s WHERE label IS NOT NULL",
                                            "SELECT COUNT(*) FROM %s WHERE label > 'a'" },
                              () -> {
                                  execute("INSERT INTO %s (pk, label, body) VALUES (1, ?, ?)", longWord, "red shoe");
                                  execute("INSERT INTO %s (pk, label, body) VALUES (2, 'short', ?)", longValue);
                                  flush();
                                  execute("INSERT INTO %s (pk, label, body) VALUES (3, 'other', ?)", "red " + longWord);
                              });
        }
    }

    @Test
    public void testStaticAndPrimaryKeyColumns() throws Throwable
    {
        assertSameIndexes(NO_COMPACTION,
                          "pk text, ck text, s text static, v text, PRIMARY KEY (pk, ck)",
                          new String[]{ "(ck)" + SAI, "(s)" + ANALYZED, "(v)" + ANALYZED },
                          new String[]{ "SELECT pk, ck FROM %s WHERE ck = 'c1'",
                                        "SELECT pk, ck FROM %s WHERE s : 'red'",
                                        "SELECT pk, ck FROM %s WHERE v : 'shoe'" },
                          () -> {
                              for (int i = 0; i < 10; i++)
                                  execute("INSERT INTO %s (pk, ck, s, v) VALUES (?, ?, 'red tree', 'red shoe')", "p" + i % 3, "c" + i);
                              flush();
                              execute("UPDATE %s SET s = 'blue tree' WHERE pk = 'p1'");
                              execute("INSERT INTO %s (pk, ck, v) VALUES ('p1', 'c1', 'blue')");
                              execute("INSERT INTO %s (pk, s) VALUES ('p5', 'red')");
                          });
    }

    @Test
    public void testTypesAndKeys() throws Throwable
    {
        ByteBuffer key = ByteBufferUtil.bytes("key");
        ByteBuffer[] keys = { key, Util.generateMurmurCollision(key, (byte) 1), Util.generateMurmurCollision(key, (byte) 2) };
        long count = assertSameIndexes(NO_COMPACTION + " AND CLUSTERING ORDER BY (c1 DESC, c2 ASC)",
                                       "pk blob, c1 int, c2 text, b blob, f boolean, t frozen<tuple<int, text>>, s text, PRIMARY KEY (pk, c1, c2)",
                                       new String[]{ "(b)" + SAI, "(f)" + SAI, "(t)" + SAI, "(s) USING 'sai' WITH OPTIONS = {'case_sensitive': false}" },
                                       new String[]{ "SELECT c1, c2 FROM %s WHERE b = 0x02",
                                                     "SELECT c1, c2 FROM %s WHERE f = true",
                                                     "SELECT c1, c2 FROM %s WHERE t = (3, 'x')",
                                                     "SELECT c1, c2 FROM %s WHERE s = 'word4'",
                                                     "SELECT c1, c2 FROM %s WHERE b IS NOT NULL" },
                                       () -> {
                                           for (int i = 0; i < 90; i++)
                                           {
                                               execute("INSERT INTO %s (pk, c1, c2, b, f, t, s) VALUES (?, ?, ?, ?, ?, ?, ?)",
                                                       keys[i % 3], i % 7, "c" + i, ByteBuffer.wrap(new byte[]{ (byte) (i % 5) }),
                                                       i % 2 == 0, tuple(i % 6, "x"), "Word" + i % 8);
                                               if (i % 30 == 29)
                                                   flush();
                                           }
                                       });
        assertThat(count).isZero();
    }

    @Test
    public void testEmptyValues() throws Throwable
    {
        assertSameIndexes(NO_COMPACTION,
                          "pk int PRIMARY KEY, b blob, s text",
                          new String[]{ "(b)" + SAI, "(s)" + SAI },
                          new String[]{ "SELECT pk FROM %s WHERE b = 0x",
                                        "SELECT pk FROM %s WHERE s = ''",
                                        "SELECT pk FROM %s WHERE s IS NOT NULL" },
                          () -> {
                              execute("INSERT INTO %s (pk, b, s) VALUES (1, 0x01, 'a')");
                              execute("INSERT INTO %s (pk, b, s) VALUES (2, 0x, '')");
                              flush();
                              execute("INSERT INTO %s (pk, b, s) VALUES (1, 0x, '')");
                              execute("INSERT INTO %s (pk, b, s) VALUES (3, 0x03, 'c')");
                          });
    }

    @Test
    public void testPositions() throws Throwable
    {
        long count = assertSameIndexes(NO_COMPACTION,
                                       "pk int PRIMARY KEY, body text",
                                       new String[]{ "(body)" + SAI + " WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}" },
                                       new String[]{ "SELECT pk FROM %s WHERE body : '\"red shoe\"'" },
                                       () -> {
                                           execute("INSERT INTO %s (pk, body) VALUES (1, 'red shoe')");
                                           flush();
                                           execute("INSERT INTO %s (pk, body) VALUES (2, 'shoe red')");
                                       });
        assertThat(count).isEqualTo(2);
        assertRows(execute("SELECT pk FROM %s WHERE body : '\"red shoe\"'"), row(1));
    }

    @Test
    public void testSSTableOfAnOlderVersion() throws Throwable
    {
        long count = assertSameBodyIndexes(() -> {
            SAIUtil.setCurrentVersion(Version.GA);
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 1, 'red shoe')");
            flush();
            SAIUtil.setCurrentVersion(Version.JA);
            execute("INSERT INTO %s (pk, ck, body) VALUES (1, 2, 'red tree')");
        });
        assertThat(count).isEqualTo(2);
    }

    @Test
    public void testTruncatedLiteralsDirectMerge() throws Throwable
    {
        String shared = "p".repeat(260);
        String longA = shared + "_alpha";
        String longB = shared + "_beta";
        String longC = "q".repeat(270) + "_gamma";
        String ciLong = "R".repeat(260) + "_Target";

        long count = assertSameIndexes(NO_COMPACTION,
                                       "pk int PRIMARY KEY, label text, ci text",
                                       new String[]{ "(label)" + SAI,
                                                     "(ci)" + SAI + " WITH OPTIONS = {'case_sensitive': false}" },
                                       new String[]{ "SELECT pk FROM %s WHERE label = '" + longA + '\'',
                                                     "SELECT pk FROM %s WHERE label = '" + longB + '\'',
                                                     "SELECT pk FROM %s WHERE label > '" + longA + "' AND label <= '" + longC + '\'',
                                                     "SELECT pk FROM %s WHERE label LIKE '%%_beta'",
                                                     "SELECT pk FROM %s WHERE label LIKE 'short-1%%'",
                                                     "SELECT COUNT(*) FROM %s WHERE label = '" + longA + '\'',
                                                     "SELECT COUNT(*) FROM %s WHERE label = 'short-5'",
                                                     "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 100",
                                                     "SELECT pk, label FROM %s ORDER BY label DESC LIMIT 100",
                                                     "SELECT pk, score() FROM %s ORDER BY ci BM25 OF '" + ciLong.toLowerCase() + "' LIMIT 10" },
                                       () -> {
                                           // SSTable 1 has truncated rows and short rows
                                           execute("INSERT INTO %s (pk, label, ci) VALUES (0, ?, ?)", longA, ciLong);
                                           execute("INSERT INTO %s (pk, label, ci) VALUES (1, ?, ?)", longB, "short-ci-1");
                                           for (int i = 2; i < 30; i++)
                                               execute("INSERT INTO %s (pk, label, ci) VALUES (?, ?, ?)", i, "short-" + i, "ci-" + i);
                                           flush();

                                           // SSTable 2 has no truncated rows
                                           for (int i = 30; i < 60; i++)
                                               execute("INSERT INTO %s (pk, label, ci) VALUES (?, ?, ?)", i, "short-" + i, "ci-" + i);
                                           flush();

                                           // SSTable 3 has truncated rows with the same cut length
                                           execute("INSERT INTO %s (pk, label, ci) VALUES (60, ?, ?)", longC, ciLong);
                                           for (int i = 61; i < 70; i++)
                                               execute("INSERT INTO %s (pk, label, ci) VALUES (?, ?, ?)", i, "short-" + i, "ci-" + i);
                                       });
        assertThat(count).isZero();
    }

    @Test
    public void testTruncatedLiteralsAllDeletedDropsMetadata() throws Throwable
    {
        String longVal = "d".repeat(300) + "_deleted";
        long count = assertSameIndexes(NO_COMPACTION,
                                       "pk int PRIMARY KEY, label text",
                                       new String[]{ "(label)" + SAI },
                                       new String[]{ "SELECT pk FROM %s WHERE label = '" + longVal + '\'',
                                                     "SELECT pk FROM %s WHERE label = 'short-2'",
                                                     "SELECT pk FROM %s WHERE label LIKE '%%_deleted'",
                                                     "SELECT COUNT(*) FROM %s WHERE label = 'short-2'",
                                                     "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 50" },
                                       () -> {
                                           execute("INSERT INTO %s (pk, label) VALUES (0, ?) USING TIMESTAMP 10", longVal);
                                           execute("INSERT INTO %s (pk, label) VALUES (1, ?) USING TIMESTAMP 10", "e".repeat(280));
                                           for (int i = 2; i < 20; i++)
                                               execute("INSERT INTO %s (pk, label) VALUES (?, ?) USING TIMESTAMP 10", i, "short-" + i);
                                           flush();

                                           execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0");
                                           execute("DELETE label FROM %s USING TIMESTAMP 20 WHERE pk = 1");
                                           for (int i = 20; i < 30; i++)
                                               execute("INSERT INTO %s (pk, label) VALUES (?, ?) USING TIMESTAMP 20", i, "short-" + i);
                                           flush();
                                           alterTable("ALTER TABLE %s WITH gc_grace_seconds = 0");
                                           sleepUninterruptibly(1100, TimeUnit.MILLISECONDS);
                                       },
                                       () -> {
                                           for (IndexContext context : getIndexContexts(KEYSPACE, currentTable()))
                                           {
                                               for (SSTableIndex index : context.getView().getIndexes())
                                               {
                                                   assertThat(index.hasTruncatedTerms()).isFalse();
                                                   for (Segment seg : index.getSegments())
                                                       assertThat(V10SegmentMeta.hasTruncatedTerms(seg.metadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA))).isFalse();
                                               }
                                           }
                                           long pushdownsBefore = countPushdowns();
                                           assertRows(execute("SELECT COUNT(*) FROM %s WHERE label = 'short-2'"), row(1L));
                                           assertThat(countPushdowns()).isEqualTo(pushdownsBefore + 1);
                                       });
        assertThat(count).isZero();
    }

    @Test
    public void testTruncatedLiteralsMultiSegmentAndMixedCopyAnalyze() throws Throwable
    {
        String shared = "m".repeat(260);
        String long0 = shared + "_00";
        String long1 = shared + "_01";
        String long40 = shared + "_40";
        String long41 = shared + "_41";

        // Multi-segment output splitting with truncated rows in some output segments and none in others
        SegmentBuilder.updateLastValidSegmentRowId(9L);
        try
        {
            long multiCount = assertSameIndexes(NO_COMPACTION,
                                                "pk int PRIMARY KEY, label text",
                                                new String[]{ "(label)" + SAI },
                                                new String[]{ "SELECT pk FROM %s WHERE label = '" + long0 + '\'',
                                                              "SELECT pk FROM %s WHERE label = '" + long41 + '\'',
                                                              "SELECT pk FROM %s WHERE label > '" + long0 + "' AND label <= '" + long41 + '\'',
                                                              "SELECT pk FROM %s WHERE label LIKE '%%_40'",
                                                              "SELECT COUNT(*) FROM %s WHERE label = '" + long1 + '\'',
                                                              "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 100",
                                                              "SELECT pk, label FROM %s ORDER BY label DESC LIMIT 100" },
                                                () -> {
                                                    execute("INSERT INTO %s (pk, label) VALUES (0, ?)", long0);
                                                    execute("INSERT INTO %s (pk, label) VALUES (1, ?)", long1);
                                                    for (int i = 2; i < 40; i++)
                                                        execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "short-" + i);
                                                    flush();

                                                    execute("INSERT INTO %s (pk, label) VALUES (40, ?)", long40);
                                                    execute("INSERT INTO %s (pk, label) VALUES (41, ?)", long41);
                                                    for (int i = 42; i < 80; i++)
                                                        execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "short-" + i);
                                                },
                                                () -> {
                                                    int truncatedSegments = 0;
                                                    int untruncatedSegments = 0;
                                                    for (IndexContext context : getIndexContexts(KEYSPACE, currentTable()))
                                                    {
                                                        for (SSTableIndex index : context.getView().getIndexes())
                                                        {
                                                            assertThat(index.getSegments().size()).isGreaterThan(1);
                                                            for (Segment seg : index.getSegments())
                                                            {
                                                                if (V10SegmentMeta.hasTruncatedTerms(seg.metadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA)))
                                                                    truncatedSegments++;
                                                                else
                                                                    untruncatedSegments++;
                                                            }
                                                        }
                                                    }
                                                    assertThat(truncatedSegments).isGreaterThan(0);
                                                    assertThat(untruncatedSegments).isGreaterThan(0);
                                                });
            assertThat(multiCount).isZero();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
        }

        // Mixed copied and analyzed truncated rows: untruncated 512B source + truncated 256B source + overwritten truncated row
        String s1Long10 = shared + "_s1_10";
        String s1Long11 = shared + "_s1_11";
        String overLong9 = shared + "_over_9";
        String s2Long22 = shared + "_s2_22";
        String s2Long23 = shared + "_s2_23";
        try (WithProperties cut256 = new WithProperties().set(SAI_LITERAL_PREFIX_BYTES, 256))
        {
            long mixedCount = assertSameIndexes(NO_COMPACTION,
                                                "pk int PRIMARY KEY, label text",
                                                new String[]{ "(label)" + SAI },
                                                new String[]{ "SELECT pk FROM %s WHERE label = '" + s1Long10 + '\'',
                                                              "SELECT pk FROM %s WHERE label = '" + overLong9 + '\'',
                                                              "SELECT pk FROM %s WHERE label = '" + s2Long22 + '\'',
                                                              "SELECT pk FROM %s WHERE label LIKE '%%_s1_11'",
                                                              "SELECT pk FROM %s WHERE label LIKE '%%_s2_23'",
                                                              "SELECT COUNT(*) FROM %s WHERE label = '" + s2Long23 + '\'',
                                                              "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 50",
                                                              "SELECT pk, label FROM %s ORDER BY label DESC LIMIT 50" },
                                                () -> {
                                                    try (WithProperties cut512 = new WithProperties().set(SAI_LITERAL_PREFIX_BYTES, 512))
                                                    {
                                                        for (int i = 0; i < 9; i++)
                                                            execute("INSERT INTO %s (pk, label) VALUES (?, ?) USING TIMESTAMP 10", i, "short-" + i);
                                                        execute("INSERT INTO %s (pk, label) VALUES (9, 'old-9') USING TIMESTAMP 10");
                                                        execute("INSERT INTO %s (pk, label) VALUES (10, ?) USING TIMESTAMP 10", s1Long10);
                                                        execute("INSERT INTO %s (pk, label) VALUES (11, ?) USING TIMESTAMP 10", s1Long11);
                                                        flush();
                                                    }
                                                    execute("INSERT INTO %s (pk, label) VALUES (9, ?) USING TIMESTAMP 20", overLong9);
                                                    for (int i = 12; i < 22; i++)
                                                        execute("INSERT INTO %s (pk, label) VALUES (?, ?) USING TIMESTAMP 20", i, "short-" + i);
                                                    execute("INSERT INTO %s (pk, label) VALUES (22, ?) USING TIMESTAMP 20", s2Long22);
                                                    execute("INSERT INTO %s (pk, label) VALUES (23, ?) USING TIMESTAMP 20", s2Long23);
                                                });
            // Only the overwritten row (pk=9) and the two >256B rows from the untruncated 512B source (pk=10,11) are analyzed
            assertThat(mixedCount).isEqualTo(3L);
        }
    }

    @Test
    public void testTruncatedLiteralsCutLengthMatchingAndFallback() throws Throwable
    {
        String v1 = "a".repeat(20) + "_first";
        String v2 = "a".repeat(40) + "_second";
        String v3 = "a".repeat(40) + "_third";
        try (WithProperties cut32 = new WithProperties().set(SAI_LITERAL_PREFIX_BYTES, 32))
        {
            long matchedCount = assertSameIndexes(NO_COMPACTION,
                                                  "pk int PRIMARY KEY, label text",
                                                  new String[]{ "(label)" + SAI },
                                                  new String[]{ "SELECT pk FROM %s WHERE label = '" + v2 + '\'',
                                                                "SELECT pk FROM %s WHERE label = '" + v3 + '\'',
                                                                "SELECT pk FROM %s WHERE label LIKE '%%_third'",
                                                                "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 50" },
                                                  () -> {
                                                      execute("INSERT INTO %s (pk, label) VALUES (1, ?)", v2);
                                                      for (int i = 2; i < 12; i++)
                                                          execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "s" + i);
                                                      flush();

                                                      execute("INSERT INTO %s (pk, label) VALUES (12, ?)", v3);
                                                      for (int i = 13; i < 22; i++)
                                                          execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "s" + i);
                                                  });
            assertThat(matchedCount).isZero();

            long fallbackCount = assertSameIndexes(NO_COMPACTION,
                                                   "pk int PRIMARY KEY, label text",
                                                   new String[]{ "(label)" + SAI },
                                                   new String[]{ "SELECT pk FROM %s WHERE label = '" + v1 + '\'',
                                                                 "SELECT pk FROM %s WHERE label = '" + v2 + '\'',
                                                                 "SELECT pk FROM %s WHERE label > '" + v1 + '\'',
                                                                 "SELECT pk FROM %s WHERE label LIKE '%%_second'",
                                                                 "SELECT COUNT(*) FROM %s WHERE label = '" + v2 + '\'',
                                                                 "SELECT pk, label FROM %s ORDER BY label ASC LIMIT 50" },
                                                   () -> {
                                                       try (WithProperties cut16 = new WithProperties().set(SAI_LITERAL_PREFIX_BYTES, 16))
                                                       {
                                                           execute("INSERT INTO %s (pk, label) VALUES (1, ?)", v1);
                                                           for (int i = 2; i < 12; i++)
                                                               execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "s" + i);
                                                           flush();
                                                       }
                                                       execute("INSERT INTO %s (pk, label) VALUES (12, ?)", v2);
                                                       for (int i = 13; i < 22; i++)
                                                           execute("INSERT INTO %s (pk, label) VALUES (?, ?)", i, "s" + i);
                                                   });
            assertThat(fallbackCount).isEqualTo(21);
        }
    }

    private long countPushdowns()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return ((TableQueryMetrics.PerTableAll) metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)).totalCountPushdowns.getCount();
    }

    @Test
    public void testRebuildAfterFailedMerge() throws Throwable
    {
        String index = writeTwoSSTables(NO_COMPACTION);
        Set<SSTableReader> inputs = getCurrentColumnFamilyStore().getLiveSSTables();
        ListAppender<ILoggingEvent> appender = attachWriterWarningAppender();
        Injection failure = newFailureOnEntry("fail_merge", V10DictionaryReader.TermsCursor.class, "next", RuntimeException.class);
        Injections.inject(failure);
        try
        {
            assertThat(compactTable()).isEqualTo(20);
        }
        finally
        {
            failure.disable();
            detachWriterWarningAppender(appender);
        }
        assertThat(appender.list).anyMatch(event -> event.getLevel() == Level.WARN
                                                    && event.getFormattedMessage().contains(index)
                                                    && inputs.stream().anyMatch(s -> event.getFormattedMessage().contains(s.descriptor.toString())));
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertThat(execute("SELECT pk FROM %s WHERE body : 'red'").size()).isEqualTo(20);
        assertThat(compactTable()).isZero();
    }

    @Test
    public void testFSReadErrorRecoveredAtOpenAndMerge() throws Throwable
    {
        assertFSReadErrorRecovered("fail_open_fsread", V10SegmentSources.class, "open");
        assertFSReadErrorRecovered("fail_merge_fsread", V10DictionaryReader.TermsCursor.class, "next");
    }

    private void assertFSReadErrorRecovered(String injectionName, Class<?> targetClass, String method) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, label text, body text) WITH " + NO_COMPACTION);
        String labelIdx = createIndex("CREATE INDEX ON %s (label)" + SAI);
        String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (pk, label, body) VALUES (?, ?, 'red shoe')", i, "label-" + (i % 5));
            if (i % 10 == 9)
                flush();
        }

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> inputs = cfs.getLiveSSTables();
        ListAppender<ILoggingEvent> appender = attachWriterWarningAppender();
        Injection failure = Injections.newCustom(injectionName)
                                      .add(InvokePointBuilder.newInvokePoint().onClass(targetClass).onMethod(method).atEntry())
                                      .add(ActionBuilder.newActionBuilder().actions()
                                                        .doThrow(FSReadError.class, Expression.quote("Injected FSReadError!"), "new java.io.IOException(\"boom\")"))
                                      .build();
        Injections.inject(failure);
        try
        {
            assertThat(compactTable()).isEqualTo(40);
        }
        finally
        {
            failure.disable();
            detachWriterWarningAppender(appender);
        }

        assertThat(appender.list).anyMatch(event -> event.getLevel() == Level.WARN
                                                    && event.getFormattedMessage().contains(bodyIdx)
                                                    && inputs.stream().anyMatch(s -> event.getFormattedMessage().contains(s.descriptor.id.toString())));
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(labelIdx))).isTrue();
        assertThat(cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(bodyIdx))).isTrue();
        assertThat(execute("SELECT pk FROM %s WHERE body : 'red'").size()).isEqualTo(20);
        assertThat(execute("SELECT pk FROM %s WHERE label = 'label-2'").size()).isEqualTo(4);
    }

    @Test
    public void testDamagedInputSegmentsRecoveredInSameCompaction() throws Throwable
    {
        IndexComponentType[] damagedComponents = { IndexComponentType.TERMS_DATA,
                                                   IndexComponentType.POSTING_LISTS,
                                                   IndexComponentType.DOC_LENGTHS };
        SSTableFormat<?, ?>[] formats = savedFormat.equals(otherFormat())
                                        ? new SSTableFormat<?, ?>[]{ savedFormat }
                                        : new SSTableFormat<?, ?>[]{ savedFormat, otherFormat() };
        for (SSTableFormat<?, ?> format : formats)
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            for (IndexComponentType componentType : damagedComponents)
                assertDamagedSegmentRecovered(NO_COMPACTION, componentType);
            assertDamagedSegmentRecovered(shards(2), IndexComponentType.TERMS_DATA);
        }
    }

    private void assertDamagedSegmentRecovered(String compaction, IndexComponentType componentType) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, label text, body text) WITH " + compaction);
        String labelIdx = createIndex("CREATE INDEX i0_" + currentTable() + " ON %s (label)" + SAI);
        String bodyIdx = createIndex("CREATE INDEX i1_" + currentTable() + " ON %s (body)" + ANALYZED);

        int rowsPerSSTable = V10PostingsWriter.MAX_INLINE_ROWS + 45;
        int totalRows = rowsPerSSTable * 2;
        Object[][] expectedBody = new Object[totalRows][];
        List<Object[]> expectedShoe = new ArrayList<>();
        List<Object[]> expectedLabel = new ArrayList<>();
        for (int i = 0; i < totalRows; i++)
        {
            String body = (i % 3 == 0 ? "red red shoe " : "red blue ") + "tok" + i;
            execute("INSERT INTO %s (pk, label, body) VALUES (?, ?, ?)", i, "label-" + (i % 10), body);
            expectedBody[i] = row(i);
            if (i % 3 == 0)
                expectedShoe.add(row(i));
            if (i % 10 == 3)
                expectedLabel.add(row(i));
            if (i == rowsPerSSTable - 1 || i == totalRows - 1)
                flush();
        }

        SSTableIndex damaged = getIndexContext(bodyIdx).getView().getIndexes().iterator().next();
        Descriptor damagedDescriptor = damaged.getSSTable().descriptor;
        IndexComponent.ForRead component = damaged.usedPerIndexComponents().get(componentType);
        assertThat(component).isNotNull();

        Path path = backingPath(component.file());
        byte[] bytes = Files.readAllBytes(path);
        if (componentType == IndexComponentType.DOC_LENGTHS)
        {
            int pos = SAICodecUtils.headerSize();
            bytes[pos] = (byte) 0xFF;
            bytes[pos + 1] = (byte) 0xFF;
            bytes[pos + 2] = (byte) 0xFF;
            bytes[pos + 3] = (byte) 0xFF;
        }
        else
        {
            bytes[64] ^= 0x55;
        }
        Files.write(path, bytes);

        ListAppender<ILoggingEvent> appender = attachWriterWarningAppender();
        try
        {
            long analyzedCount = compactTable();
            // only the damaged body index is rebuilt from rows; label stays copied
            assertThat(analyzedCount).isEqualTo(totalRows);
        }
        finally
        {
            detachWriterWarningAppender(appender);
        }

        assertThat(appender.list).anyMatch(event -> event.getLevel() == Level.WARN
                                                    && event.getFormattedMessage().contains(damagedDescriptor.toString())
                                                    && event.getFormattedMessage().contains(bodyIdx));

        if (compaction.equals(NO_COMPACTION))
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        else
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSizeGreaterThan(1);

        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE body : 'red'"), expectedBody);
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE body : 'shoe'"), expectedShoe.toArray(new Object[0][]));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE label = 'label-3'"), expectedLabel.toArray(new Object[0][]));

        Object[][] bm25AfterCompaction = getRows(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'red shoe' LIMIT 20"));
        Map<String, byte[]> filesAfterCompaction = indexFileContents();

        rebuildTableIndexes();

        assertThat(bm25AfterCompaction).isDeepEqualTo(getRows(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'red shoe' LIMIT 20")));
        Map<String, byte[]> rebuilt = indexFileContents();
        assertThat(filesAfterCompaction.keySet()).isEqualTo(rebuilt.keySet());
        for (Map.Entry<String, byte[]> file : filesAfterCompaction.entrySet())
            assertThat(Arrays.equals(file.getValue(), rebuilt.get(file.getKey()))).as(file.getKey()).isTrue();
        assertThat(getIndexContext(labelIdx).getView().getIndexes()).isNotEmpty();
    }

    private static ListAppender<ILoggingEvent> attachWriterWarningAppender()
    {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger(SSTableIndexWriter.class);
        logger.addAppender(appender);
        return appender;
    }

    private static void detachWriterWarningAppender(ListAppender<ILoggingEvent> appender)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(SSTableIndexWriter.class);
        logger.detachAppender(appender);
        appender.stop();
    }

    @Test
    public void testSmallFloatQuantizedDocLengthsParityAfterMerge() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + NO_COMPACTION);
        String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);

        int[] lengths = { 3, 41, 59, 130, 200, 500 };
        long expectedExactTerms = 0;
        for (int i = 0; i < 60; i++)
        {
            int targetLen = lengths[i % lengths.length];
            expectedExactTerms += targetLen;
            StringBuilder body = new StringBuilder(targetLen * 4);
            body.append(i % 2 == 0 ? "red shoe" : "red blue");
            for (int t = 2; t < targetLen; t++)
                body.append(" x");
            execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, body.toString());
            if (i == 29 || i == 59)
                flush();
        }

        long processedBefore = getIndexContext(bodyIdx).getIndexMetrics().orElseThrow().compactionTermsProcessedCount.getCount();
        assertThat(compactTable()).isZero();
        long processedAfter = getIndexContext(bodyIdx).getIndexMetrics().orElseThrow().compactionTermsProcessedCount.getCount();
        assertThat(processedAfter - processedBefore).isEqualTo(expectedExactTerms);

        Object[][] bm25AfterMerge = getRows(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'red shoe' LIMIT 30"));
        Map<String, byte[]> filesAfterMerge = indexFileContents();

        rebuildTableIndexes();

        assertThat(bm25AfterMerge).isDeepEqualTo(getRows(execute("SELECT pk, score() FROM %s ORDER BY body BM25 OF 'red shoe' LIMIT 30")));
        Map<String, byte[]> rebuilt = indexFileContents();
        assertThat(filesAfterMerge.keySet()).isEqualTo(rebuilt.keySet());
        for (Map.Entry<String, byte[]> file : filesAfterMerge.entrySet())
            assertThat(Arrays.equals(file.getValue(), rebuilt.get(file.getKey()))).as(file.getKey()).isTrue();
    }

    @Test
    public void testDropIndexDuringMerge() throws Throwable
    {
        String index = writeTwoSSTables(NO_COMPACTION);
        Injections.Barrier barrier = holdMerge("hold_merge_for_drop", 2);
        try
        {
            CompletableFuture<Void> compaction = CompletableFuture.runAsync(this::compactTable);
            waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1));
            dropIndex("DROP INDEX %s." + index);
            barrier.countDown();
            compaction.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            barrier.countDown();
            barrier.disable();
        }
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertThat(sstable.components()).noneMatch(c -> c.name.contains(index));
        assertThat(execute("SELECT pk FROM %s").size()).isEqualTo(20);
    }

    @Test
    public void testStopCompactionDuringMerge() throws Throwable
    {
        writeTwoSSTables(NO_COMPACTION);
        assertStopDuringMerge("MAJOR_COMPACTION", 1, this::compactTable);
    }

    @Test
    public void testStopPartsOfCompactionDuringMerge() throws Throwable
    {
        // each part writes one sstable, so it ends with the merge
        writeTwoSSTables(shards(2));
        assertStopDuringMerge("MAJOR_COMPACTION", 2, () -> getCurrentColumnFamilyStore().forceMajorCompaction(false, 2));
    }

    @Test
    public void testStopGarbageCollectionDuringMerge() throws Throwable
    {
        writeTwoSSTables(NO_COMPACTION);
        assertStopDuringMerge("GARBAGE_COLLECT", 1, () -> {
            try
            {
                getCurrentColumnFamilyStore().garbageCollect(CompactionParams.TombstoneOption.ROW, 1);
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * @param merges how many merges run at the same time
     */
    private void assertStopDuringMerge(String type, int merges, Runnable operation) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> before = cfs.getLiveSSTables();
        Injections.Barrier barrier = holdMerge("hold_merge_for_stop_" + type + merges, merges + 1);
        try
        {
            CompletableFuture<Void> running = CompletableFuture.runAsync(operation);
            waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1));
            CompactionManager.instance.stopCompaction(type);
            barrier.countDown();
            running.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);
        }
        finally
        {
            barrier.countDown();
            barrier.disable();
        }
        assertThat(cfs.getLiveSSTables()).isEqualTo(before);
        assertThat(execute("SELECT pk FROM %s WHERE body : 'red'").size()).isEqualTo(20);
        // it didn't fail, so the next one merges
        assertThat(compactTable()).isZero();
        assertThat(cfs.getLiveSSTables()).doesNotContainAnyElementsOf(before);
    }

    private static Injections.Barrier holdMerge(String name, int parties) throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier(name, parties, false)
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(SegmentBuilder.MergedStringSegmentBuilder.class)
                                                                      .onMethod("flushInternal"))
                                               .build();
        Injections.inject(barrier);
        return barrier;
    }

    @Test
    public void testDirectMergeDropsSkipListShadowedPostings() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, title text, body text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'skiplist' AND allow_multi_column_bm25 = true AND " + NO_COMPACTION);
        createIndex("CREATE INDEX ON %s (title)" + ANALYZED);
        createIndex("CREATE INDEX ON %s (body)" + ANALYZED);

        long baseTs = System.currentTimeMillis() * 1000L;
        // Dirty SkipListMemtable flush with partition deletion + partial overwrite and range tombstone + partial overwrite.
        execute("INSERT INTO %s (pk, ck, title, body) VALUES (1, 1, 'ghost', 'init') USING TIMESTAMP ?", baseTs);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1", baseTs + 10L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (1, 1, 'live') USING TIMESTAMP ?", baseTs + 20L);

        execute("INSERT INTO %s (pk, ck, title, body) VALUES (2, 1, 'ghost', 'init') USING TIMESTAMP ?", baseTs);
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 2 AND ck >= 1 AND ck <= 2", baseTs + 10L);
        execute("INSERT INTO %s (pk, ck, body) VALUES (2, 1, 'live') USING TIMESTAMP ?", baseTs + 20L);

        for (int i = 0; i < 40; i++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (10, ?, 'red shoe blue stone', 'sand tree river') USING TIMESTAMP ?", i, baseTs + 20L);
        flush();

        // Second clean SSTable so compaction merges segments via V10SegmentSources.
        for (int i = 0; i < 40; i++)
            execute("INSERT INTO %s (pk, ck, title, body) VALUES (20, ?, 'red shoe blue stone', 'sand tree river') USING TIMESTAMP ?", i, baseTs + 20L);
        flush();

        long analyzedCount = compactTable();
        assertThat(analyzedCount).as("compaction must copy terms via V10SegmentSources").isZero();

        assertThat(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'ghost' LIMIT 10")).isEmpty();
        assertThat(execute("SELECT pk, ck FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'live' LIMIT 10")).hasSize(2);
    }

    private String writeTwoSSTables(String compaction) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + compaction);
        String index = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (pk, body) VALUES (?, 'red shoe')", i);
            if (i % 10 == 9)
                flush();
        }
        return index;
    }
}
