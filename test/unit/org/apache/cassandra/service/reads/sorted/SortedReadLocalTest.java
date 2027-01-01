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
package org.apache.cassandra.service.reads.sorted;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.GuardrailsOptions;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.SortedReadResponse;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a replica answers to a {@link SortedReadCommand}.
 */
public class SortedReadLocalTest extends SAITester
{
    private static final int ROWS = 400;
    private static final Token ZERO = new Murmur3Partitioner.LongToken(0);

    @Before
    public void createRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, t text, x int, s int static, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        disableCompaction();
        for (String column : new String[]{ "v", "t", "x" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
        {
            if (i == 150 || i == 300)
                flush();
            execute("INSERT INTO %s (k, c, v, t, x) VALUES (?, ?, ?, ?, ?)", i % 40, i, i % 3 == 0 ? 7 : i, i % 5 == 0 ? "same" : "t" + i, i % 10);
        }
        // overwritten, deleted and expired rows, and one without a value
        for (int i = 0; i < ROWS; i += 23)
            execute("UPDATE %s SET v = ?, t = 'new' WHERE k = ? AND c = ?", -i, i % 40, i);
        for (int i = 1; i < ROWS; i += 31)
            execute("DELETE FROM %s WHERE k = ? AND c = ?", i % 40, i);
        execute("DELETE FROM %s WHERE k = 3 AND c > 200");
        execute("DELETE v, t FROM %s WHERE k = 5 AND c = 5");
        execute("DELETE FROM %s WHERE k = 9");
        execute("INSERT INTO %s (k, s) VALUES (9, 1)");
    }

    @Test
    public void testListsThatGoOn()
    {
        for (String order : new String[]{ "v ASC", "v DESC", "t ASC", "t DESC" })
        {
            assertHits("SELECT * FROM %s ORDER BY " + order + " LIMIT 1000", null, row -> true);
            assertHits("SELECT * FROM %s WHERE x = 5 ORDER BY " + order + " LIMIT 1000", null, row -> x(row) == 5);
            assertHits("SELECT * FROM %s WHERE x >= 3 ORDER BY " + order + " LIMIT 1000", null, row -> x(row) >= 3);
        }
        assertHits("SELECT * FROM %s WHERE v = 7 ORDER BY v LIMIT 1000", null, row -> value(row, "v") == 7);
        assertHits("SELECT * FROM %s WHERE v > 100 ORDER BY v DESC LIMIT 1000", null, row -> value(row, "v") > 100);
    }

    /**
     * The index sorts some types by bytes that are different for equal values.
     */
    @Test
    public void testValuesWithSeveralForms()
    {
        ByteBuffer empty = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        for (Version version : new Version[]{ Version.EC, Version.GA, Version.JA })
        {
            assertHitsOfType(version, "boolean", bytes("00"), bytes("01"), bytes("02"), bytes("7f"), bytes("80"), bytes("ff"), empty);
            // -NaN, -Infinity, -0.0, 0.0, Infinity and two NaN
            assertHitsOfType(version, "float", bytes("ffc00000"), bytes("ff800000"), bytes("80000000"), bytes("00000000"), bytes("7f800000"), bytes("7fc00000"), bytes("7fc00001"), empty);
            assertHitsOfType(version, "double", bytes("fff8000000000000"), bytes("8000000000000000"), bytes("0000000000000000"), bytes("7ff8000000000000"), bytes("7ff8000000000001"), empty);
            assertHitsOfType(version, "bigint", bytes("8000000000000000"), bytes("ffffffffffffffff"), bytes("0000000000000000"), bytes("7fffffffffffffff"), empty);
            assertHitsOfType(version, "text", bytes("00"), bytes("0000"), bytes("61"), bytes("6100"), bytes("610061"), bytes("6101"), empty);
            assertHitsOfType(version, "ascii", bytes("00"), bytes("61"), bytes("6100"), bytes("7f"), empty);
        }
    }

    /**
     * The index of format JA has only the beginning of these texts.
     */
    @Test
    public void testLongTexts()
    {
        ByteBuffer[] texts = new ByteBuffer[6];
        for (int i = 0; i < texts.length; i++)
            texts[i] = ByteBufferUtil.bytes("x".repeat(20_000) + (char) ('f' - i) + "y".repeat(i));
        assertHitsOfType(Version.JA, "text", texts);
    }

    private static ByteBuffer bytes(String hex)
    {
        return ByteBufferUtil.hexToBytes(hex);
    }

    /**
     * Each value is in an sstable and in the memtable, and the lists end between equal values.
     */
    private void assertHitsOfType(Version version, String type, ByteBuffer... values)
    {
        SAIUtil.setCurrentVersion(version);
        try
        {
            createTable("CREATE TABLE %s (k int, c int, v " + type + ", x int, PRIMARY KEY (k, c))");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
            for (int i = 0; i < 4 * values.length; i++)
            {
                if (i == 2 * values.length)
                    flush();
                execute("INSERT INTO %s (k, c, v, x) VALUES (?, ?, ?, ?)", i % 5, i, values[i % values.length].duplicate(), i % 2);
            }
            for (String order : new String[]{ " ASC", " DESC" })
            {
                assertHits("SELECT * FROM %s ORDER BY v" + order + " LIMIT 1000", null, row -> true, 1, 2, 3, 1000);
                assertHits("SELECT * FROM %s WHERE x = 1 ORDER BY v" + order + " LIMIT 1000", null, row -> x(row) == 1, 1, 2, 1000);
            }
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    @Test
    public void testRowsOfOtherRanges()
    {
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(ZERO, new Murmur3Partitioner.LongToken(Long.MAX_VALUE / 2));
        for (String order : new String[]{ "v", "t DESC" })
        {
            assertHits("SELECT * FROM %s ORDER BY " + order + " LIMIT 1000", ranges, row -> true);
            assertHits("SELECT * FROM %s WHERE x >= 6 ORDER BY " + order + " LIMIT 1000", ranges, row -> x(row) >= 6);
        }
    }

    @Test
    public void testHitsOfPartitions()
    {
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 1000");
        List<SortedPlace> expected = places(query, null, row -> true).stream().filter(place -> key(place) == 1 || key(place) == 4).collect(Collectors.toList());
        List<DecoratedKey> partitions = new ArrayList<>();
        for (int k : new int[]{ 1, 4 })
            partitions.add(query.metadata().partitioner.decorateKey(Int32Type.instance.decompose(k)));
        Collections.sort(partitions);
        SortedReadCommand command = SortedReadCommand.hitsOfPartitions(query, partitions, query.clusteringIndexFilter(partitions.get(0)), new BitSet(), 1000, null, 0, 0, 0);
        assertThat(run(command).hits).extracting(hit -> hit.place).isEqualTo(expected);
    }

    @Test
    public void testDigests() throws Throwable
    {
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 1000");
        List<SortedReadResponse.Hit> hits = run(command(query, 1000, null, 0, MessagingService.current_version)).hits;
        assertThat(hits).allMatch(hit -> hit.row == null);

        // the rows are the same in one sstable, and so are those that are read by key
        flush();
        compact();
        assertThat(run(command(query, 1000, null, 0, MessagingService.current_version)).hits).extracting(hit -> hit.digest)
                                                                                             .isEqualTo(hits.stream().map(hit -> hit.digest).collect(Collectors.toList()));
        SortedReadCommand command = command(query, 1000, null, 0, MessagingService.current_version);
        List<ReadResponse> rows = run(SortedReadCommand.rows(query, hits.stream().map(hit -> hit.place.key).collect(Collectors.toList()), Long.MAX_VALUE, 0)).rows;
        assertThat(rows).hasSameSizeAs(hits);
        for (int i = 0; i < rows.size(); i++)
            assertThat(command.digest(partition(rows.get(i), command))).isEqualTo(hits.get(i).digest);
    }

    /**
     * Whether a replica finds the older deletion depends on the sstables that it has to read.
     */
    @Test
    public void testDigestsWithOlderDeletion() throws Throwable
    {
        Set<ByteBuffer> digests = new HashSet<>();
        for (int flushes = 0; flushes < 4; flushes++)
        {
            createTable("CREATE TABLE %s (k int, c int, v int, w int, m map<int, int>, s int static, PRIMARY KEY (k, c))");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            if (flushes != 0)
            {
                execute("DELETE FROM %s USING TIMESTAMP 7 WHERE k = 1");
                execute("DELETE FROM %s USING TIMESTAMP 8 WHERE k = 1 AND c > 0");
                execute("DELETE FROM %s USING TIMESTAMP 9 WHERE k = 1 AND c = 1");
            }
            if (flushes > 1)
                flush();
            execute("INSERT INTO %s (k, c, v, w, m) VALUES (1, 1, 2, 2, {1: 1, 2: 2}) USING TIMESTAMP 20");
            if (flushes > 2)
                flush();
            PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 10");
            SortedReadCommand command = command(query, 10, null, 0, MessagingService.current_version);
            SortedReadResponse.Hit hit = run(command).hits.get(0);
            digests.add(hit.digest);
            ReadResponse row = run(SortedReadCommand.rows(query, List.of(hit.place.key), Long.MAX_VALUE, 0)).rows.get(0);
            digests.add(command.digest(partition(row, command)));
        }
        assertThat(digests).hasSize(1);
    }

    /**
     * The rows that were read but not given yet are all in memory.
     */
    @Test
    public void testLargeRowsAreNotReadAhead()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, note text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        int rowBytes = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 8 / 10;
        String note = "x".repeat(rowBytes);
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (k, v, note) VALUES (?, ?, ?)", i, i, note);
            if (i % 30 == 29)
                flush();
        }
        SortedReadCommand command = command(query("SELECT * FROM %s ORDER BY v LIMIT 100"), 100, null, 0, 0);
        int given = 0;
        long most = 0;
        StorageAttachedIndexSearcher searcher = (StorageAttachedIndexSearcher) command.indexSearcher();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = searcher.search(controller))
        {
            for (; partitions.hasNext(); given++)
            {
                most = Math.max(most, searcher.queryContext().snapshot().keysFetched - given);
                partitions.next().close();
            }
        }
        assertThat(given).isEqualTo(100);
        assertThat(most).isLessThan(15);
    }

    @Test
    public void testSSTablesOfOtherRanges()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        List<DecoratedKey> keys = new ArrayList<>();
        for (int i = 0; i < 100; i++)
            keys.add(getCurrentColumnFamilyStore().getPartitioner().decorateKey(Int32Type.instance.decompose(i)));
        Collections.sort(keys);
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", Int32Type.instance.compose(keys.get(i).getKey()), i);
            if (i % 10 == 9)
                flush();
        }
        ReplicatedRanges ranges = new ReplicatedRanges();
        ranges.add(keys.get(9).getToken(), keys.get(19).getToken());
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v DESC LIMIT 100");
        SortedReadCommand command = SortedReadCommand.hitsOfRanges(query, query.dataRange(), ranges, null, 100, null, 0, 0, 0);
        StorageAttachedIndexSearcher searcher = (StorageAttachedIndexSearcher) command.indexSearcher();
        int rows = 0;
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = searcher.search(controller))
        {
            for (; partitions.hasNext(); rows++)
                partitions.next().close();
        }
        assertThat(rows).isEqualTo(10);
        assertThat(searcher.queryContext().snapshot().sstablesHit).isEqualTo(1);
    }

    @Test
    public void testOtherOrders()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, x int, t text, a vector<float, 2>, PRIMARY KEY (k, c))");
        for (String column : new String[]{ "v", "x", "a" })
            createIndex("CREATE CUSTOM INDEX ON %s(" + column + ") USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, c, v, x, t, a) VALUES (1, 1, 1, 1, 'a b', [1, 1])");
        for (String order : new String[]{ "v NULLS FIRST", "v DESC NULLS LAST", "v, x", "t BM25 OF 'a'", "a ANN OF [1, 2]" })
        {
            PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY " + order + " LIMIT 10");
            assertThatThrownBy(() -> run(command(query, 10, null, 0, 0))).as(order).isInstanceOf(UnsupportedOperationException.class);
        }
    }

    /**
     * The time passes while the only row is read.
     */
    @Test
    public void testTimeoutOfRowByKey() throws Throwable
    {
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 10");
        SortedReadCommand command = SortedReadCommand.rows(query, List.of(rowKey(query, 2, 2)), Long.MAX_VALUE, 0);
        Injection pause = Injections.newPause("read_of_row", 1000)
                                    .add(InvokePointBuilder.newInvokePoint().onClass(SinglePartitionReadCommand.class).onMethod("queryMemtableAndDisk").atEntry())
                                    .build();
        Injections.inject(pause);
        try
        {
            command.setMonitoringTime(approxTime.now(), false, MILLISECONDS.toNanos(500), 0);
            assertThatThrownBy(() -> run(command)).isInstanceOf(QueryCancelledException.class);
        }
        finally
        {
            pause.disable();
        }
    }

    /**
     * They are in the metrics of the table, but the thresholds only count those of the hits.
     */
    @Test
    public void testRowsThatAreNotHits()
    {
        // newer formats sort the rows that match without their values
        SAIUtil.setCurrentVersion(Version.EC);
        try
        {
            assertRowsThatAreNotHits();
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    private void assertRowsThatAreNotHits()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(x) USING 'StorageAttachedIndex'");
        int rows = 3000;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (k, v, x) VALUES (?, ?, ?)", i, i, i % 2);
        flush();
        // of the values by which the rows that match are sorted
        String unplanned = " WITH optimizer_options = {'query_optimization_level': '0'}";
        run(command(query("SELECT * FROM %s WHERE x = 1 ORDER BY v LIMIT 5" + unplanned), 5, null, 0, 0));
        assertThat(mostLiveRows()).isBetween(rows / 2L, rows - 1L);
        // of rows that have another place in the order since the flush
        for (int i = 0; i < rows - 5; i++)
            execute("UPDATE %s SET v = ? WHERE k = ?", rows + i, i);
        run(command(query("SELECT * FROM %s ORDER BY v LIMIT 5"), 5, null, 0, 0));
        assertThat(mostLiveRows()).isGreaterThanOrEqualTo(rows);

        for (int i = 0; i < 40; i++)
            execute("DELETE FROM %s WHERE k = ?", i);
        GuardrailsOptions guardrails = DatabaseDescriptor.getGuardrailsConfig();
        int warn = guardrails.getTombstoneWarnThreshold();
        int fail = guardrails.getTombstoneFailThreshold();
        guardrails.setTombstonesThreshold(5, 10);
        try
        {
            long before = getCurrentColumnFamilyStore().metric.tombstoneScannedCounter.getCount();
            SortedReadResponse response = run(command(query("SELECT * FROM %s ORDER BY v LIMIT 5"), 5, null, 0, 0));
            assertThat(response.hits).hasSize(5);
            assertThat(response.rowsLeftOut).isGreaterThanOrEqualTo(rows - 5);
            assertThat(getCurrentColumnFamilyStore().metric.tombstoneScannedCounter.getCount() - before).isEqualTo(40);
        }
        finally
        {
            guardrails.setTombstonesThreshold(warn, fail);
        }
    }

    /**
     * The static value matches for all rows of the partition, whose keys and values are read to sort them.
     */
    @Test
    public void testRowsOfStaticMatch()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, s int static, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        execute("UPDATE %s SET s = 1 WHERE k = 1");
        for (int i = 0; i < 200; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (1, ?, ?)", i, i);
        String filterFirst = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
        SortedReadResponse response = run(command(query("SELECT * FROM %s WHERE s = 1 ORDER BY v LIMIT 1" + filterFirst), 1, null, 0, 0));
        assertThat(response.hits).hasSize(1);
        assertThat(response.rowsLeftOut).isGreaterThanOrEqualTo(400);
    }

    /**
     * @return those of the largest read until now
     */
    private long mostLiveRows()
    {
        return getCurrentColumnFamilyStore().metric.liveScannedHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax();
    }

    /**
     * The thresholds are those of the request, not of each of its rows.
     */
    @Test
    public void testTombstonesOfRowsByKey()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, m map<int, int>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 10");
        List<RowKey> keys = new ArrayList<>();
        for (int k = 0; k < 5; k++)
        {
            execute("INSERT INTO %s (k, c, v) VALUES (?, 1, 1)", k);
            execute("DELETE m[1], m[2], m[3] FROM %s WHERE k = ? AND c = 1", k);
            keys.add(rowKey(query, k, 1));
        }
        GuardrailsOptions guardrails = DatabaseDescriptor.getGuardrailsConfig();
        int warn = guardrails.getTombstoneWarnThreshold();
        int fail = guardrails.getTombstoneFailThreshold();
        guardrails.setTombstonesThreshold(5, 10);
        try
        {
            assertThat(run(SortedReadCommand.rows(query, keys.subList(0, 3), Long.MAX_VALUE, 0)).rows).hasSize(3);
            assertThatThrownBy(() -> run(SortedReadCommand.rows(query, keys, Long.MAX_VALUE, 0))).isInstanceOf(TombstoneOverwhelmingException.class);
        }
        finally
        {
            guardrails.setTombstonesThreshold(warn, fail);
        }
    }

    @Test
    public void testDigestsWithStaticColumn() throws Throwable
    {
        for (boolean isSelected : new boolean[]{ false, true })
        {
            PartitionRangeReadCommand query = query("SELECT k, v" + (isSelected ? ", s" : "") + " FROM %s ORDER BY v LIMIT 1");
            SortedReadCommand command = command(query, 1, null, 0, MessagingService.current_version);
            SortedReadResponse.Hit before = run(command).hits.get(0);
            execute("INSERT INTO %s (k, s) VALUES (?, ?)", key(before.place), isSelected ? 1 : 2);
            SortedReadResponse.Hit after = run(command).hits.get(0);
            assertThat(after.place).isEqualTo(before.place);
            assertThat(after.digest.equals(before.digest)).isEqualTo(!isSelected);
        }
    }

    @Test
    public void testRowsWithHits()
    {
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 1000");
        List<SortedReadResponse.Hit> hits = run(command(query, 20, null, Long.MAX_VALUE, 0)).hits;
        assertThat(hits).hasSize(20).allMatch(hit -> hit.digest == null && hit.row != null);

        // after the first one that doesn't fit, no other comes
        hits = run(command(query, 20, null, 1000, 0)).hits;
        long rows = hits.stream().takeWhile(hit -> hit.row != null).count();
        assertThat(rows).isBetween(1L, 19L);
        assertThat(hits).hasSize(20).filteredOn(hit -> hit.row != null).hasSize((int) rows);

        ReplicatedRanges withRows = new ReplicatedRanges();
        withRows.add(ZERO, new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
        hits = run(SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, withRows, 1000, null, Long.MAX_VALUE, 0, 0)).hits;
        assertThat(hits).allMatch(hit -> (hit.row != null) == withRows.contains(hit.place.key.partitionKey.getToken()));
    }

    @Test
    public void testRowsByKey()
    {
        PartitionRangeReadCommand query = query("SELECT * FROM %s ORDER BY v LIMIT 1000");
        // a row, one that a range tombstone covers, one without a row, one of a deleted partition, and the first partition again
        List<RowKey> keys = List.of(rowKey(query, 2, 2), rowKey(query, 3, 243), rowKey(query, 2, 3), rowKey(query, 9, 9), rowKey(query, 2, 42));
        SortedReadCommand command = SortedReadCommand.rows(query, keys, Long.MAX_VALUE, 0);
        List<ImmutableBTreePartition> partitions = run(command).rows.stream().map(row -> partition(row, command)).collect(Collectors.toList());
        assertThat(partitions).extracting(partition -> partition.lastRow() != null).containsExactly(true, false, false, false, true);
        assertThat(partitions.get(1).deletionInfo().hasRanges()).isTrue();
        assertThat(partitions.get(2).isEmpty()).isTrue();
        assertThat(partitions.get(3).partitionLevelDeletion().isLive()).isFalse();
        assertThat(partitions.get(4).lastRow().clustering()).isEqualTo(Clustering.make(Int32Type.instance.decompose(42)));

        // at least one comes, even if it is too large
        assertThat(run(SortedReadCommand.rows(query, keys, 0, 0)).rows).hasSize(1);
        assertThat(run(SortedReadCommand.rows(query, keys, 1, 0)).rows).hasSize(1);
    }

    /**
     * Asks for lists of a few hits, each from the last place of the one before.
     */
    private void assertHits(String select, ReplicatedRanges ranges, Predicate<Row> filter)
    {
        assertHits(select, ranges, filter, 7, 60, 1000);
    }

    private void assertHits(String select, ReplicatedRanges ranges, Predicate<Row> filter, int... limits)
    {
        PartitionRangeReadCommand query = query(select);
        List<SortedPlace> expected = places(query, ranges, filter);
        assertThat(expected).isNotEmpty();
        for (int limit : limits)
        {
            List<SortedPlace> found = new ArrayList<>();
            SortedReadResponse response;
            do
            {
                SortedPlace after = found.isEmpty() ? null : found.get(found.size() - 1);
                response = run(SortedReadCommand.hitsOfRanges(query, query.dataRange(), ranges, null, limit, after, 0, 0, 0));
                for (SortedReadResponse.Hit hit : response.hits)
                    found.add(hit.place);
                assertThat(response.isLast || response.hits.size() == limit).isTrue();
            }
            while (!response.isLast);
            assertThat(found).as(select + ", " + limit + " hits").isEqualTo(expected);
        }
    }

    /**
     * @return the places of the rows that a scan of the table finds, in their order
     */
    private List<SortedPlace> places(PartitionRangeReadCommand query, ReplicatedRanges ranges, Predicate<Row> filter)
    {
        SortedOrder order = query.indexQueryPlan().sortedOrder();
        List<SortedPlace> places = new ArrayList<>();
        for (FilteredPartition partition : Util.getAll(parseReadCommand("SELECT * FROM %s")))
        {
            if (ranges != null && !ranges.contains(partition.partitionKey().getToken()))
                continue;
            for (RowIterator rows = partition.rowIterator(); rows.hasNext();)
            {
                Row row = rows.next();
                SortedPlace place = order.place(RowKey.of(partition.partitionKey(), row.clustering(), query.metadata().comparator), row, query.nowInSec());
                if (place != null && filter.test(row))
                    places.add(place);
            }
        }
        places.sort(SortedPlace.comparator(false));
        return places;
    }

    private PartitionRangeReadCommand query(String select)
    {
        return (PartitionRangeReadCommand) parseReadCommand(select);
    }

    private static SortedReadCommand command(PartitionRangeReadCommand query, int hits, SortedPlace after, long maxRowBytes, int digestVersion)
    {
        return SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, hits, after, maxRowBytes, digestVersion, 0);
    }

    private static SortedReadResponse run(SortedReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            return (SortedReadResponse) command.createResponse(partitions, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);
        }
    }

    private static ImmutableBTreePartition partition(ReadResponse response, SortedReadCommand command)
    {
        try (UnfilteredPartitionIterator partitions = response.makeIterator(command);
             UnfilteredRowIterator partition = partitions.next())
        {
            return ImmutableBTreePartition.create(partition);
        }
    }

    private static RowKey rowKey(PartitionRangeReadCommand query, int k, int c)
    {
        return RowKey.of(query.metadata().partitioner.decorateKey(Int32Type.instance.decompose(k)), Clustering.make(Int32Type.instance.decompose(c)), query.metadata().comparator);
    }

    private static int key(SortedPlace place)
    {
        return Int32Type.instance.compose(place.key.partitionKey.getKey());
    }

    private int x(Row row)
    {
        return value(row, "x");
    }

    private int value(Row row, String column)
    {
        return Int32Type.instance.compose(row.getCell(getCurrentColumnFamilyStore().metadata().getColumn(ByteBufferUtil.bytes(column))).buffer());
    }
}
