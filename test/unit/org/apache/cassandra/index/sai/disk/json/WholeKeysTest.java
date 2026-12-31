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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assume.assumeFalse;

/**
 * The keys of the rows of tables with and without clustering columns, compared with lists of them in memory.
 */
@RunWith(Parameterized.class)
public class WholeKeysTest
{
    private static final Comparator<Place> ORDER = Comparator.<Place>comparingLong(place -> place.token)
                                                             .thenComparing(place -> place.key, ByteBufferUtil::compareUnsigned)
                                                             .thenComparing(place -> place.clustering, ByteBufferUtil::compareUnsigned);

    @Parameterized.Parameters(name = "mapped: {0}")
    public static Object[] parameters()
    {
        return new Object[]{ true, false };
    }

    @Parameterized.Parameter
    public boolean isMapped;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.enableChunkCache(64);
    }

    private static class Place
    {
        final long token;
        final ByteBuffer key;
        final ByteBuffer clustering;

        private Place(long token, ByteBuffer key, ByteBuffer clustering)
        {
            this.token = token;
            this.key = key;
            this.clustering = clustering;
        }
    }

    private static final class Row extends Place
    {
        private final long timestamp;
        private final long hash;

        private Row(Partition partition, ByteBuffer clustering, long timestamp, long hash)
        {
            super(partition.token, partition.key, clustering);
            this.timestamp = timestamp;
            this.hash = hash;
        }
    }

    private static final class Partition extends Place
    {
        private final long deletion;
        private int first;
        private int end;

        private Partition(long token, ByteBuffer key, long deletion)
        {
            super(token, key, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            this.deletion = deletion;
        }
    }

    /** What a file has. */
    private static final class Rows
    {
        private final List<Partition> partitions = new ArrayList<>();
        private final List<Row> rows = new ArrayList<>();

        /**
         * Adds a partition after all others, with clusterings in any order.
         */
        private void add(long token, ByteBuffer key, long deletion, List<ByteBuffer> clusterings, Random random, int bitsOfTime)
        {
            Partition partition = new Partition(token, key, deletion);
            partition.first = rows.size();
            clusterings.sort(ByteBufferUtil::compareUnsigned);
            for (ByteBuffer clustering : clusterings)
            {
                if (partition.first < rows.size() && rows.get(rows.size() - 1).clustering.equals(clustering))
                    continue;
                long hash = random.nextInt(10) == 0 ? KeyedRows.DELETION : 1 + (random.nextLong() >>> 17);
                rows.add(new Row(partition, clustering, bitsOfTime == 0 ? 5 : random.nextLong() >> Long.SIZE - bitsOfTime, hash));
            }
            partition.end = rows.size();
            if (partition.first < partition.end || deletion != RowKeysReader.NO_DELETION)
                partitions.add(partition);
        }

        private int firstFrom(Place place, boolean isAfter)
        {
            int found = Collections.binarySearch(rows, place, ORDER);
            return found >= 0 ? found + (isAfter ? 1 : 0) : -found - 1;
        }

        private long deletionOf(Place place)
        {
            for (Partition partition : partitions)
            {
                if (partition.token == place.token && partition.key.equals(place.key))
                    return partition.deletion;
            }
            return RowKeysReader.NO_DELETION;
        }
    }

    private static ByteBuffer bytes(Random random, int maxLength)
    {
        byte[] bytes = new byte[random.nextInt(maxLength + 1)];
        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) (random.nextInt(3) == 0 ? 0 : random.nextInt(4) == 0 ? 0xFF : random.nextInt(3));
        return ByteBuffer.wrap(bytes);
    }

    /**
     * @param maxRows of a partition
     */
    private static Rows random(Random random, int partitions, int maxRows, int maxKeyLength, int maxClusteringLength)
    {
        return random(random, partitions, maxRows, maxKeyLength, maxClusteringLength, true);
    }

    private static Rows random(Random random, int partitions, int maxRows, int maxKeyLength, int maxClusteringLength, boolean hasClusterings)
    {
        Rows rows = new Rows();
        List<Place> places = new ArrayList<>();
        for (int i = 0; i < partitions; i++)
            // several partitions have one token
            places.add(new Place(random.nextInt(4) == 0 ? random.nextInt(3) - 1 : random.nextLong(), bytes(random, maxKeyLength), ByteBufferUtil.EMPTY_BYTE_BUFFER));
        places.sort(ORDER);
        int bitsOfTime = random.nextInt(3) * 32;
        Place last = null;
        for (Place place : places)
        {
            if (last != null && ORDER.compare(last, place) == 0)
                continue;
            last = place;
            if (!hasClusterings)
            {
                rows.add(place.token, place.key, RowKeysReader.NO_DELETION, new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, bitsOfTime);
                continue;
            }
            List<ByteBuffer> clusterings = new ArrayList<>();
            ByteBuffer start = bytes(random, maxClusteringLength);
            for (int i = random.nextInt(maxRows + 1); i > 0; i--)
                clusterings.add(ByteBufferUtil.bytes("c" + ByteBufferUtil.bytesToHex(start) + ByteBufferUtil.bytesToHex(bytes(random, maxClusteringLength))));
            rows.add(place.token, place.key, random.nextInt(4) == 0 ? random.nextInt(100) : RowKeysReader.NO_DELETION, clusterings, random, bitsOfTime);
        }
        return rows;
    }

    private SegmentFiles write(Rows rows) throws IOException
    {
        return write(rows, true);
    }

    private SegmentFiles write(Rows rows, boolean hasClusterings) throws IOException
    {
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        try (RowKeysWriter writer = new RowKeysWriter(files, hasClusterings))
        {
            for (Partition partition : rows.partitions)
            {
                writer.startPartition(partition.token, partition.key, partition.deletion);
                for (Row row : rows.rows.subList(partition.first, partition.end))
                    writer.add(row.clustering, row.timestamp, row.hash);
            }
            assertThat(writer.rows()).isEqualTo(rows.rows.size());
            writer.finish();
        }
        try (SegmentWriter segment = new SegmentWriter(files, rows.rows.size(), 4096))
        {
            segment.finish();
        }
        return files;
    }

    private RowKeysReader open(SegmentFiles files) throws IOException
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            return new RowKeysReader(segment);
        }
    }

    private static void assertSameRows(Rows expected, RowKeysReader keys, boolean hasClusterings) throws IOException
    {
        assertThat(keys.rowCount()).isEqualTo(expected.rows.size());
        assertThat(keys.isEmpty()).isEqualTo(expected.partitions.isEmpty());
        assertThat(keys.hasDeletions()).isEqualTo(expected.partitions.stream().anyMatch(partition -> partition.deletion != RowKeysReader.NO_DELETION));
        if (!expected.partitions.isEmpty())
        {
            assertThat(keys.firstToken()).isEqualTo(expected.partitions.get(0).token);
            assertThat(keys.lastToken()).isEqualTo(expected.partitions.get(expected.partitions.size() - 1).token);
        }
        try (RowKeysReader copy = keys.copyForMerge(); RowKeysReader.Cursor cursor = copy.cursor())
        {
            boolean hasRow = cursor.seek(Long.MIN_VALUE);
            for (int i = 0; i < expected.rows.size(); i++, hasRow = cursor.advance())
            {
                Row row = expected.rows.get(i);
                assertThat(hasRow).isTrue();
                assertThat(cursor.row()).isEqualTo(i);
                assertThat(cursor.token()).isEqualTo(row.token);
                assertThat(cursor.key()).isEqualTo(row.key);
                assertThat(cursor.clustering()).isEqualTo(row.clustering);
                assertThat(cursor.timestamp()).isEqualTo(row.timestamp);
                assertThat(cursor.hash()).isEqualTo(row.hash);
            }
            assertThat(hasRow).isFalse();
        }
        if (!hasClusterings)
            return;
        try (RowKeysReader.Partitions cursor = keys.partitions(); RowKeysReader.Partitions deletions = keys.partitions())
        {
            for (Partition partition : expected.partitions)
            {
                assertThat(cursor.advance()).isTrue();
                assertThat(cursor.token()).isEqualTo(partition.token);
                assertThat(cursor.key()).isEqualTo(partition.key);
                assertThat(cursor.deletion()).isEqualTo(partition.deletion);
                assertThat(cursor.firstRow()).isEqualTo(partition.first);
                assertThat(cursor.endRow()).isEqualTo(partition.end);
                if (partition.deletion == RowKeysReader.NO_DELETION)
                    continue;
                assertThat(deletions.advanceToDeletion()).isTrue();
                assertThat(deletions.key()).isEqualTo(partition.key);
                assertThat(deletions.deletion()).isEqualTo(partition.deletion);
            }
            assertThat(cursor.advance()).isFalse();
            assertThat(deletions.advanceToDeletion()).isFalse();
        }
    }

    private static void assertPlaces(Rows expected, RowKeysReader.Cursor cursor, Place place) throws IOException
    {
        int row = expected.firstFrom(place, false);
        boolean isThere = row < expected.firstFrom(place, true);
        assertThat(cursor.find(place.token, place.key, place.clustering)).isEqualTo(isThere ? row : -1);
        assertThat(cursor.firstRowFrom(place.token, place.key, place.clustering)).isEqualTo(row);
        assertThat(cursor.firstRowAfter(place.token, place.key, place.clustering)).isEqualTo(isThere ? row + 1 : row);

        int first = 0;
        int end = 0;
        int firstOfToken = 0;
        int endOfToken = 0;
        for (Row other : expected.rows)
        {
            int order = Long.compare(other.token, place.token);
            firstOfToken += order < 0 ? 1 : 0;
            endOfToken += order <= 0 ? 1 : 0;
            order = order != 0 ? order : ByteBufferUtil.compareUnsigned(other.key, place.key);
            first += order < 0 ? 1 : 0;
            end += order <= 0 ? 1 : 0;
        }
        assertThat(cursor.firstRowFrom(place.token, place.key, null)).isEqualTo(first);
        assertThat(cursor.firstRowAfter(place.token, place.key, null)).isEqualTo(end);
        assertThat(cursor.firstRowFrom(place.token, null, null)).isEqualTo(firstOfToken);
        assertThat(cursor.firstRowAfter(place.token, null, null)).isEqualTo(endOfToken);

        long deletion = expected.deletionOf(place);
        assertThat(cursor.partitionDeletion(place.token, place.key)).isEqualTo(deletion);
        for (long timestamp : new long[]{ Long.MIN_VALUE + 1, 4, 5, 6, 50, Long.MAX_VALUE })
        {
            boolean isHidden = isThere && (expected.rows.get(row).timestamp > timestamp
                                           || expected.rows.get(row).timestamp == timestamp && expected.rows.get(row).hash == KeyedRows.DELETION);
            assertThat(cursor.hides(place.token, place.key, place.clustering, timestamp)).isEqualTo(isHidden || deletion >= timestamp);
        }
    }

    private void assertAll(Rows expected, Random random, boolean hasClusterings) throws IOException
    {
        SegmentFiles files = write(expected, hasClusterings);
        try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
        {
            assertSameRows(expected, keys, hasClusterings);
            for (int i = 0; i < 200; i++)
            {
                ByteBuffer randClust = hasClusterings ? bytes(random, 4) : ByteBufferUtil.EMPTY_BYTE_BUFFER;
                Place place = new Place(random.nextInt(3) - 1, bytes(random, 4), randClust);
                if (!expected.rows.isEmpty() && i % 3 > 0)
                {
                    int number = random.nextInt(expected.rows.size());
                    Row row = expected.rows.get(number);
                    assertThat(cursor.token(number)).isEqualTo(row.token);
                    assertThat(cursor.tokenBefore(number)).isLessThanOrEqualTo(row.token);
                    assertThat(cursor.key(number)).isEqualTo(row.key);
                    assertThat(cursor.clustering(number)).isEqualTo(row.clustering);
                    assertThat(cursor.timestamp(number)).isEqualTo(row.timestamp);
                    assertThat(cursor.hash(number)).isEqualTo(row.hash);
                    place = i % 3 == 1 ? row : new Place(row.token, row.key, randClust);
                }
                else if (!expected.partitions.isEmpty() && i % 2 == 0)
                {
                    place = expected.partitions.get(random.nextInt(expected.partitions.size()));
                }
                assertPlaces(expected, cursor, place);
            }
            int start = random.nextInt(expected.rows.size() + 1);
            int row = start;
            for (boolean hasRow = cursor.seekRow(start); hasRow; hasRow = cursor.advance())
                assertThat(cursor.clustering()).isEqualTo(expected.rows.get(row++).clustering);
            assertThat(row).isEqualTo(expected.rows.size());
            assertThatThrownBy(() -> cursor.key(expected.rows.size())).isInstanceOf(IndexOutOfBoundsException.class);
        }
        ChunksInUse.assertNone();
    }

    @Test
    public void testRandomRows() throws Exception
    {
        for (int seed = 0; seed < 50; seed++)
        {
            Random random = new Random(seed);
            boolean hasClusterings = seed % 2 == 0;
            int[] sizes = { 0, 1, 3, 40, 400 };
            assertAll(random(random, sizes[seed % 5], sizes[seed / 5 % 5], random.nextBoolean() ? 3 : 60, random.nextBoolean() ? 3 : 100, hasClusterings), random, hasClusterings);
        }
    }

    @Test
    public void testEmptyAndMismatchedSegment() throws Exception
    {
        for (boolean hasClusterings : new boolean[]{ false, true })
        {
            SegmentFiles files = write(new Rows(), hasClusterings);
            try (RowKeysReader reader = open(files); RowKeysReader.Cursor keys = reader.cursor())
            {
                assertThat(reader.isEmpty()).isTrue();
                assertThat(keys.firstRowFrom(Long.MIN_VALUE)).isZero();
                assertThatThrownBy(() -> keys.tokenBefore(0)).isInstanceOf(IndexOutOfBoundsException.class);
                assertThat(reader.damage()).isNull();
            }
            SegmentFiles mismatched = new SegmentFiles(new File(folder.newFolder()));
            try (RowKeysWriter writer = new RowKeysWriter(mismatched, hasClusterings); SegmentWriter segment = new SegmentWriter(mismatched, 100, 4096))
            {
                writer.finish();
                segment.finish();
            }
            assertThatThrownBy(() -> open(mismatched)).isInstanceOf(CorruptSSTableException.class);
        }
    }

    /**
     * A key of zeros and long clusterings fit without giving every row a page of its own.
     */
    @Test
    public void testLongKeys() throws Exception
    {
        Random random = new Random(1);
        for (byte[] key : new byte[][]{ new byte[65_535], "x".repeat(65_535).getBytes(), "x".repeat(2000).getBytes() })
        {
            Rows rows = new Rows();
            for (int partition = 0; partition < 3; partition++)
            {
                List<ByteBuffer> clusterings = new ArrayList<>();
                for (int i = 0; i < 1000; i++)
                    clusterings.add(ByteBufferUtil.bytes("clustering " + i));
                clusterings.add(ByteBuffer.wrap(new byte[70_000]));
                clusterings.add(ByteBuffer.wrap(new byte[70_001]));
                rows.add(partition, ByteBuffer.wrap(key), partition == 1 ? 7 : RowKeysReader.NO_DELETION, clusterings, random, 0);
            }
            SegmentFiles files = write(rows, true);
            try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
            {
                assertSameRows(rows, keys, true);
                for (int i = 0; i < 50; i++)
                    assertPlaces(rows, cursor, rows.rows.get(random.nextInt(rows.rows.size())));
            }
            assertThat(files.file(SegmentFiles.Component.ROW_KEYS).length()).isLessThan(10_000_000);
        }

        // Long keys without clustering columns, including reading ahead the full page
        Rows plain = new Rows();
        plain.add(1, ByteBuffer.wrap(new byte[65_535]), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);
        plain.add(2, ByteBuffer.wrap("y".repeat(65_535).getBytes()), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);
        assertAll(plain, random, false);
        if (!isMapped)
        {
            SegmentFiles files = write(plain, false);
            File rowKeys = files.file(SegmentFiles.Component.ROW_KEYS).toCanonical();
            try (RowKeysReader keys = open(files); Prefetches prefetches = new Prefetches(); RowKeysReader.Cursor cursor = keys.cursor(prefetches))
            {
                long fullAvailable = prefetches.available();
                ChunkCache.instance.clear();
                cursor.askForKeys(new int[]{ 0 }, 1);
                prefetches.start();
                Awaitility.await().untilAsserted(() -> assertThat(prefetches.available()).isEqualTo(fullAvailable));
                int loaded = ChunkCache.instance.sizeOfFile(rowKeys);
                assertThat(loaded).isGreaterThanOrEqualTo(16);
                assertThat(cursor.key(0)).isEqualTo(plain.rows.get(0).key);
                assertThat(ChunkCache.instance.sizeOfFile(rowKeys)).isEqualTo(loaded);

                ChunkCache.instance.clear();
                cursor.askForPlace(2, plain.rows.get(1).key, null);
                do
                {
                    prefetches.start();
                }
                while (cursor.askForRestOfPlaces(steps -> {}));
                prefetches.start();
                Awaitility.await().untilAsserted(() -> assertThat(prefetches.available()).isEqualTo(fullAvailable));
                loaded = ChunkCache.instance.sizeOfFile(rowKeys);
                assertThat(loaded).isGreaterThanOrEqualTo(16);
                assertThat(cursor.find(2, plain.rows.get(1).key)).isEqualTo(1);
                assertThat(ChunkCache.instance.sizeOfFile(rowKeys)).isEqualTo(loaded);
            }
        }
    }

    /**
     * Pages with uniform or clustered tokens and mixed key lengths without clustering columns.
     */
    @Test
    public void testPagesOfRows() throws Exception
    {
        Random random = new Random(1);
        for (int kind = 0; kind < 5; kind++)
        {
            for (int count : new int[]{ 1, 50, 5000 })
            {
                SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
                long[] tokens = random.longs(count).map(token -> random.nextInt(3) > 0 ? token : token >> 50).sorted().toArray();
                ByteBuffer[] written = new ByteBuffer[count];
                try (RowKeysWriter writer = new RowKeysWriter(files, false))
                {
                    for (int row = 0; row < count; row++)
                    {
                        if (kind % 2 == 0)
                            tokens[row] = Long.MIN_VALUE + (row + 1) * (Long.MAX_VALUE / count * 2);
                        int length = kind < 2 ? 0 : kind == 2 ? random.nextInt(1000) : kind == 3 ? random.nextInt(100) == 0 ? 10_000 : 5 : row < count / 2 ? 0 : 1500;
                        written[row] = ByteBufferUtil.bytes(String.format("key %06d", row) + "x".repeat(length));
                        writer.add(tokens[row], written[row], row, 1);
                    }
                    writer.finish();
                }
                try (SegmentWriter segment = new SegmentWriter(files, count, 4096))
                {
                    segment.finish();
                }
                try (RowKeysReader reader = open(files))
                {
                    for (int i = 0; i < Math.min(count, 400); i++)
                    {
                        int row = count <= 400 ? i : random.nextInt(count);
                        try (RowKeysReader.Cursor keys = reader.cursor())
                        {
                            assertThat(keys.key(row)).isEqualTo(written[row]);
                            assertThat(keys.token(row)).isEqualTo(tokens[row]);
                        }
                        try (RowKeysReader.Cursor keys = reader.cursor())
                        {
                            long token = i % 3 == 0 ? random.nextLong() : tokens[row] + i % 2;
                            assertThat(keys.firstRowFrom(token)).isEqualTo((int) Arrays.stream(tokens).filter(other -> other < token).count());
                            assertThat(keys.tokenBefore(row)).isLessThanOrEqualTo(tokens[row]);
                        }
                    }
                    try (RowKeysReader.Cursor keys = reader.cursor())
                    {
                        assertThat(keys.firstRowFrom(Long.MIN_VALUE)).isZero();
                        assertThat(keys.firstRowFrom(Long.MAX_VALUE)).isEqualTo(tokens[count - 1] == Long.MAX_VALUE ? count - 1 : count);
                    }
                }
            }
        }
    }

    /**
     * An sstable can have nothing but the deletion of a partition, which takes rows of others away.
     */
    @Test
    public void testDeletionsWithoutRows() throws Exception
    {
        Random random = new Random(1);
        ByteBuffer key = ByteBufferUtil.bytes("tenant");
        Rows deletion = new Rows();
        deletion.add(5, key, 100, new ArrayList<>(), random, 0);
        Rows rows = new Rows();
        rows.add(5, key, RowKeysReader.NO_DELETION, new ArrayList<>(List.of(ByteBufferUtil.bytes("a"), ByteBufferUtil.bytes("z"))), random, 0);
        Rows others = new Rows();
        others.add(5, ByteBufferUtil.bytes("tenant 2"), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(ByteBufferUtil.bytes("b"))), random, 0);
        assertAll(deletion, random, true);
        try (RowKeysReader ofDeletion = open(write(deletion)); RowKeysReader ofRows = open(write(rows)); RowKeysReader ofOthers = open(write(others)); RowKeysReader none = open(write(new Rows())))
        {
            assertThat(ofDeletion.rowCount()).isZero();
            assertThat(ofDeletion.overlaps(ofRows)).isTrue();
            assertThat(ofRows.overlaps(ofDeletion)).isTrue();
            assertThat(ofDeletion.overlaps(ofOthers)).isFalse();
            assertThat(ofRows.overlaps(ofOthers)).isFalse();
            assertThat(none.overlaps(ofRows)).isFalse();
            assertThat(ofRows.overlaps(none)).isFalse();
            try (RowKeysReader.Cursor cursor = ofRows.cursor(); RowKeysReader.Cursor newer = ofDeletion.cursor())
            {
                assertThat(cursor.firstRowWithin(ofDeletion)).isZero();
                assertThat(cursor.endRowWithin(ofDeletion)).isEqualTo(2);
                assertThat(newer.hides(5, key, ByteBufferUtil.bytes("a"), 100)).isTrue();
                assertThat(newer.hides(5, key, ByteBufferUtil.bytes("a"), 101)).isFalse();
            }
        }
    }

    /**
     * The bounds are shorter than the keys, but never leave out a row.
     */
    @Test
    public void testRowsWithinAnotherSegment() throws Exception
    {
        for (int seed = 0; seed < 80; seed++)
        {
            Random random = new Random(seed);
            boolean hasClusterings = seed % 2 == 0;
            // the bounds of long keys are shortened
            int length = seed % 4 < 2 ? 3 : 150;
            Rows[] both = { random(random, 1 + random.nextInt(4), 20, length, length, hasClusterings), random(random, 1 + random.nextInt(4), 20, length, length, hasClusterings) };
            try (RowKeysReader left = open(write(both[0], hasClusterings)); RowKeysReader right = open(write(both[1], hasClusterings)); RowKeysReader.Cursor cursor = left.cursor())
            {
                int first = cursor.firstRowWithin(right);
                int end = cursor.endRowWithin(right);
                for (int i = 0; i < both[0].rows.size(); i++)
                {
                    Row row = both[0].rows.get(i);
                    boolean isWithin = i >= first && i < end;
                    boolean inRight = both[1].firstFrom(row, false) < both[1].firstFrom(row, true) || both[1].deletionOf(row) != RowKeysReader.NO_DELETION;
                    if (inRight)
                    {
                        assertThat(isWithin).as("seed %d", seed).isTrue();
                        assertThat(left.overlaps(right)).isTrue();
                        assertThat(right.overlaps(left)).isTrue();
                    }
                }
                if (!hasClusterings && length == 3)
                {
                    boolean overlaps = !both[0].rows.isEmpty() && !both[1].rows.isEmpty()
                                       && ORDER.compare(both[0].rows.get(0), both[1].rows.get(both[1].rows.size() - 1)) <= 0
                                       && ORDER.compare(both[1].rows.get(0), both[0].rows.get(both[0].rows.size() - 1)) <= 0;
                    assertThat(left.overlaps(right)).as("seed %d", seed).isEqualTo(overlaps);
                    int expectedFirst = overlaps ? both[0].firstFrom(both[1].rows.get(0), false) : both[0].rows.size();
                    int expectedEnd = overlaps ? both[0].firstFrom(both[1].rows.get(both[1].rows.size() - 1), true) : both[0].rows.size();
                    assertThat(first).as("seed %d", seed).isEqualTo(expectedFirst);
                    assertThat(end).as("seed %d", seed).isEqualTo(expectedEnd);
                }
            }
        }
    }

    /**
     * Such a key has no short bound, as nothing is left of it without the highest bytes.
     */
    @Test
    public void testLastKeyOfHighestBytes() throws Exception
    {
        Random random = new Random(1);
        byte[] highest = new byte[100];
        Arrays.fill(highest, (byte) 0xFF);
        ByteBuffer clustering = ByteBufferUtil.bytes("c");
        Rows last = new Rows();
        last.add(0x10FF, ByteBuffer.wrap(highest), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(clustering)), random, 0);
        Rows rows = new Rows();
        for (long token : new long[]{ 0x10FF, 0x1142, 0x2000 })
            rows.add(token, ByteBufferUtil.bytes("k"), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(clustering)), random, 0);
        try (RowKeysReader keys = open(write(rows)); RowKeysReader others = open(write(last)); RowKeysReader.Cursor cursor = keys.cursor(); RowKeysReader.Cursor other = others.cursor())
        {
            assertThat(cursor.firstRowWithin(others)).isEqualTo(1);
            assertThat(cursor.find(0x1142, ByteBufferUtil.bytes("k"), clustering)).isEqualTo(1);
            assertThat(cursor.endRowWithin(others)).isEqualTo(3);
            assertThat(other.firstRowWithin(keys)).isZero();
            assertThat(other.endRowWithin(keys)).isEqualTo(1);
        }
    }

    /**
     * A merge goes through the rows of several segments side by side, and searches look up keys at various strides.
     */
    @Test
    public void testFindRowsOfAnotherSegmentInOrder() throws Exception
    {
        Random random = new Random(1);
        for (boolean hasClusterings : new boolean[]{ true, false })
        {
            Rows all = hasClusterings ? random(random, 30, 2000, 10, 20, true) : random(random, 6000, 1, 10, 0, false);
            for (int part : new int[]{ 1, 2, 50, 3000 })
            {
                Rows some = new Rows();
                for (Partition partition : all.partitions)
                {
                    List<ByteBuffer> clusterings = new ArrayList<>();
                    for (Row row : all.rows.subList(partition.first, partition.end))
                    {
                        if (random.nextInt(part) == 0)
                            clusterings.add(row.clustering);
                    }
                    some.add(partition.token, partition.key, partition.deletion, clusterings, random, 0);
                }
                try (RowKeysReader keys = open(write(all, hasClusterings)); RowKeysReader others = open(write(some, hasClusterings));
                     RowKeysReader.Cursor cursor = keys.cursor(); RowKeysReader.Cursor other = others.cursor())
                {
                    for (boolean hasRow = other.seek(Long.MIN_VALUE); hasRow; hasRow = other.advance())
                    {
                        int found = cursor.find(other);
                        Row row = some.rows.get(other.row());
                        assertThat(found).isEqualTo(all.firstFrom(row, false));
                        assertThat(other.compareTo(row.token, row.key, row.clustering)).isZero();
                        if (hasClusterings)
                            assertThat(other.compareTo(row.token, row.key, ByteBufferUtil.EMPTY_BYTE_BUFFER)).isPositive();
                    }
                    for (boolean hasRow = cursor.seek(Long.MIN_VALUE); hasRow; hasRow = cursor.advance())
                    {
                        Row row = all.rows.get(cursor.row());
                        int found = some.firstFrom(row, false);
                        assertThat(other.find(cursor)).isEqualTo(found < some.firstFrom(row, true) ? found : -1);
                    }
                }
            }
        }

        // Strided and random look-ups over repeated tokens spanning page boundaries
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        int count = 20_000;
        long[] tokens = new long[count];
        try (RowKeysWriter writer = new RowKeysWriter(files, false))
        {
            long token = Long.MIN_VALUE + 1;
            for (int row = 0; row < count; row++)
            {
                token += random.nextInt(50) == 0 ? 0 : 2 + random.nextInt(10);
                tokens[row] = token;
                writer.add(token, ByteBufferUtil.bytes(String.format("key %06d", row)), row, 1);
            }
            writer.finish();
        }
        try (SegmentWriter segment = new SegmentWriter(files, count, 4096))
        {
            segment.finish();
        }
        try (RowKeysReader reader = open(files))
        {
            for (int step : new int[]{ 1, 7, 90, 150, 1000, 0 })
            {
                try (RowKeysReader.Cursor keys = reader.cursor())
                {
                    int row = 0;
                    for (int i = 0; i < 3000 && row < count; i++)
                    {
                        row = step == 0 ? random.nextInt(count) : row + random.nextInt(2 * step);
                        if (row >= count)
                            break;
                        assertThat(keys.find(tokens[row], ByteBufferUtil.bytes(String.format("key %06d", row)))).isEqualTo(row);
                        assertThat(keys.find(tokens[row], ByteBufferUtil.bytes("another"))).isEqualTo(-1);
                        assertThat(keys.find(tokens[row] + 1, ByteBufferUtil.bytes(String.format("key %06d", row)))).isEqualTo(-1);
                    }
                    assertThat(keys.find(tokens[count - 1] + 1, ByteBufferUtil.bytes("another"))).isEqualTo(-1);
                }
            }
        }
    }

    /**
     * The table takes 1.1 and 1.10 for one row, and keeps descending clusterings in their order.
     */
    @Test
    public void testClusteringsOfTypes() throws Exception
    {
        ClusteringComparator comparator = new ClusteringComparator(ReversedType.getInstance(UTF8Type.instance), DecimalType.instance);
        CompositeType keyType = CompositeType.getInstance(UTF8Type.instance, UTF8Type.instance);
        ByteBuffer key = keyType.decompose("", "a\0b");
        long token = Murmur3Partitioner.instance.getToken(key).getLongValue();
        List<ByteBuffer> clusterings = new ArrayList<>();
        for (String text : new String[]{ "b", "a", "" })
        {
            for (String number : new String[]{ "-1", "1.1", "100" })
                clusterings.add(clustering(comparator, key, text, number));
        }
        List<ByteBuffer> inOrder = new ArrayList<>(clusterings);
        Rows rows = new Rows();
        rows.add(token, key, RowKeysReader.NO_DELETION, clusterings, new Random(1), 0);
        assertThat(clusterings).isEqualTo(inOrder);
        try (RowKeysReader keys = open(write(rows)); RowKeysReader.Cursor cursor = keys.cursor())
        {
            assertThat(cursor.key(0)).isEqualTo(key);
            assertThat(cursor.find(token, key, clustering(comparator, key, "a", "1.10"))).isEqualTo(4);
            assertThat(cursor.find(token, key, clustering(comparator, key, "", "1E+2"))).isEqualTo(8);
            assertThat(cursor.find(token, key, clustering(comparator, key, "a", "1.11"))).isEqualTo(-1);
        }
    }

    private static ByteBuffer clustering(ClusteringComparator comparator, ByteBuffer key, String text, String number)
    {
        Clustering<?> clustering = Clustering.make(UTF8Type.instance.decompose(text), DecimalType.instance.decompose(new BigDecimal(number)));
        return RowKey.of(Murmur3Partitioner.instance.decorateKey(key), clustering, comparator).clusteringBytes();
    }

    /**
     * What is read is never something else than what was written, for both clustered and plain tables, including directory damage and truncation.
     */
    @Test
    public void testDamagedPages() throws Exception
    {
        Random random = new Random(1);
        for (boolean hasClusterings : new boolean[]{ true, false })
        {
            Rows rows = hasClusterings ? random(random, 40, 40, 20, 20, true) : random(random, 1000, 1, 20, 0, false);
            SegmentFiles files = write(rows, hasClusterings);
            Path file = files.file(SegmentFiles.Component.ROW_KEYS).toPath();
            byte[] bytes = Files.readAllBytes(file);
            int payloadEnd = bytes.length - 16;
            // Targeted header, length, flags, partition, row, key, clustering positions plus random sample
            int[] offsets = new int[]{
                RowKeysPage.BYTES + RowKeysPage.PLACE_OF_LENGTH,
                RowKeysPage.BYTES + RowKeysPage.PLACE_OF_FIRST_ROW,
                RowKeysPage.BYTES + RowKeysPage.PLACE_OF_ROWS,
                RowKeysPage.BYTES + RowKeysPage.PLACE_OF_TIME_BYTES,
                RowKeysPage.BYTES + RowKeysPage.PLACE_OF_FLAGS,
                RowKeysPage.BYTES + RowKeysPage.HEADER_BYTES,
                RowKeysPage.BYTES + 200,
                RowKeysPage.BYTES + 2000,
                payloadEnd - 1
            };
            for (int i = 0; i < offsets.length + 10; i++)
            {
                int pos = i < offsets.length ? offsets[i] : RowKeysPage.BYTES + random.nextInt(payloadEnd - RowKeysPage.BYTES);
                byte[] damaged = bytes.clone();
                damaged[pos] ^= 1 << random.nextInt(Byte.SIZE);
                Files.delete(file);
                Files.write(file, damaged);
                try (RowKeysReader keys = open(files))
                {
                    assertThatThrownBy(() -> assertSameRows(rows, keys, hasClusterings)).isInstanceOf(CorruptSSTableException.class);
                    if (hasClusterings)
                        assertThatThrownBy(() -> countPartitions(keys)).isInstanceOf(CorruptSSTableException.class);
                    assertThat(keys.damage()).isNotNull();
                }
            }
            Files.write(file, bytes);

            // Damage PagesOfRowKeys directory and RowKeys page checksums in Meta.db
            Path meta = files.file(SegmentFiles.Component.META).toPath();
            byte[] metaBytes = Files.readAllBytes(meta);
            SegmentHead.Entry dir;
            SegmentHead.Entry checksumsEntry;
            try (SegmentReader seg = new SegmentReader(files))
            {
                dir = seg.head().entry(MetaWriter.PAGES_OF_ROW_KEYS);
                checksumsEntry = seg.head().entry(MetaWriter.CHECKSUMS);
            }
            for (SegmentHead.Entry part : new SegmentHead.Entry[]{ dir, checksumsEntry })
            {
                for (int i = 0; i < 10; i++)
                {
                    byte[] damaged = metaBytes.clone();
                    damaged[(int) part.place + random.nextInt((int) part.length)] ^= 1 << random.nextInt(Byte.SIZE);
                    Files.write(meta, damaged);
                    try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
                    {
                        assertThatThrownBy(() -> {
                            for (int r = 0; r < rows.rows.size(); r += 10)
                                cursor.tokenBefore(r);
                            for (int r = 0; r < rows.rows.size(); r += 10)
                                cursor.key(r);
                        }).isInstanceOf(CorruptSSTableException.class);
                    }
                    catch (CorruptSSTableException expected)
                    {
                        // page checksum check on Meta.db rejected the damaged page
                    }
                }
            }
            Files.write(meta, metaBytes);

            // Truncated file
            for (int length : new int[]{ 100, bytes.length - 17, bytes.length - 1 })
            {
                Files.delete(file);
                Files.write(file, Arrays.copyOf(bytes, length));
                if (isMapped)
                {
                    assertThatThrownBy(() -> open(files)).isInstanceOf(CorruptSSTableException.class);
                }
                else
                {
                    try (RowKeysReader keys = open(files))
                    {
                        assertThatThrownBy(() -> {
                            assertSameRows(rows, keys, hasClusterings);
                            keys.compareChecksum();
                        }).isInstanceOf(CorruptSSTableException.class);
                        assertThat(keys.damage()).isNotNull();
                    }
                }
            }
        }
    }

    private static Rows rowsOfPartitions(int partitions, boolean hasClusterings)
    {
        Random random = new Random(12);
        Rows rows = new Rows();
        for (int i = 0; i < partitions; i++)
            rows.add(i, ByteBufferUtil.bytes("key " + i), RowKeysReader.NO_DELETION, new ArrayList<>(List.of(hasClusterings ? ByteBufferUtil.bytes("c" + i) : ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);
        return rows;
    }

    /**
     * A damaged read from storage is retried and succeeds without marking the file damaged, while persistent damage fails, both for searches and merges.
     */
    @Test
    public void testPagesThatCameDamaged() throws Throwable
    {
        assumeFalse(isMapped);
        for (boolean hasClusterings : new boolean[]{ true, false })
        {
            Rows expected = rowsOfPartitions(1000, hasClusterings);
            SegmentFiles files = write(expected, hasClusterings);
            File file = files.file(SegmentFiles.Component.ROW_KEYS);
            trieTargetOffset = RowKeysPage.BYTES + 1000;
            Injections.inject(Injections.newCustom("damage_row_keys")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("read").atExit())
                                        .add(ActionBuilder.newActionBuilder().conditions().when("$0.filePath().equals(" + Expression.quote(file.path()) + ")")
                                                          .actions().doAction(WholeKeysTest.class.getName() + ".corruptTrieRead($1, $2)"))
                                        .build());
            try
            {
                for (boolean forMerge : new boolean[]{ false, true })
                {
                    ChunkCache.instance.clear();
                    trieDamageRemaining.set(1);
                    trieDamageApplied.set(0);
                    try (RowKeysReader keys = open(files);
                         RowKeysReader target = forMerge ? keys.copyForMerge() : null;
                         RowKeysReader.Cursor cursor = (forMerge ? target : keys).cursor())
                    {
                        for (int i = 0; i < expected.rows.size(); i++)
                            assertThat(cursor.key(i)).isEqualTo(expected.rows.get(i).key);
                        assertThat(trieDamageApplied.get()).isEqualTo(1);
                        assertThat(keys.damage()).isNull();
                    }

                    ChunkCache.instance.clear();
                    trieDamageRemaining.set(10);
                    trieDamageApplied.set(0);
                    try (RowKeysReader keys = open(files);
                         RowKeysReader target = forMerge ? keys.copyForMerge() : null;
                         RowKeysReader.Cursor cursor = (forMerge ? target : keys).cursor())
                    {
                        assertThatThrownBy(() -> {
                            for (int i = 0; i < expected.rows.size(); i++)
                                cursor.key(i);
                        }).isInstanceOf(CorruptSSTableException.class);
                        assertThat(trieDamageApplied.get()).isGreaterThanOrEqualTo(2);
                        assertThat(keys.damage()).isNotNull();
                    }
                }
            }
            finally
            {
                Injections.deleteAll();
                trieDamageRemaining.set(0);
            }
        }
    }

    /**
     * A comparison of two segments reads their keys past the pages that searches use.
     */
    @Test
    public void testDamageThatACopyFinds() throws Exception
    {
        for (boolean hasClusterings : new boolean[]{ true, false })
        {
            SegmentFiles files = write(rowsOfPartitions(1000, hasClusterings), hasClusterings);
            File file = files.file(SegmentFiles.Component.ROW_KEYS);
            byte[] bytes = Files.readAllBytes(file.toPath());
            bytes[bytes.length / 2] ^= 1;
            Files.write(file.toPath(), bytes);
            try (RowKeysReader keys = open(files); RowKeysReader copy = keys.copyForMerge(); RowKeysReader.Cursor cursor = copy.cursor())
            {
                assertThatThrownBy(() -> {
                    while (cursor.advance())
                        cursor.key(cursor.row());
                }).isInstanceOf(CorruptSSTableException.class);
                assertThat(keys.damage()).isNotNull();
            }
        }
    }

    /**
     * Each page is as it was written, but not where it was written.
     */
    @Test
    public void testExchangedPages() throws Exception
    {
        for (boolean hasClusterings : new boolean[]{ true, false })
        {
            Rows rows = hasClusterings ? random(new Random(1), 40, 40, 20, 20, true) : random(new Random(1), 1000, 1, 20, 0, false);
            SegmentFiles files = write(rows, hasClusterings);
            Path file = files.file(SegmentFiles.Component.ROW_KEYS).toPath();
            byte[] bytes = Files.readAllBytes(file);
            byte[] page = Arrays.copyOfRange(bytes, 2 * RowKeysPage.BYTES, 3 * RowKeysPage.BYTES);
            System.arraycopy(bytes, 4 * RowKeysPage.BYTES, bytes, 2 * RowKeysPage.BYTES, RowKeysPage.BYTES);
            System.arraycopy(page, 0, bytes, 4 * RowKeysPage.BYTES, RowKeysPage.BYTES);
            Files.delete(file);
            Files.write(file, bytes);
            int refusedByKey = 0;
            int refusedByRow = 0;
            try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
            {
                for (int i = 0; i < rows.rows.size(); i++)
                {
                    Row row = rows.rows.get(i);
                    try
                    {
                        assertThat(cursor.find(row.token, row.key, row.clustering)).isEqualTo(i);
                    }
                    catch (CorruptSSTableException e)
                    {
                        refusedByKey++;
                    }
                    try
                    {
                        assertThat(cursor.clustering(i)).isEqualTo(row.clustering);
                    }
                    catch (CorruptSSTableException e)
                    {
                        refusedByRow++;
                    }
                }
            }
            assertThat(refusedByKey).isPositive().isLessThan(rows.rows.size());
            assertThat(refusedByRow).isPositive().isLessThan(rows.rows.size());
        }
    }

    /**
     * Only look-ups into tokens spanning more than two pages need a trie, and ask for its pages together even under eviction or cancellation.
     */
    @Test(timeout = 60_000)
    public void testPagesOfTheTrieAreAskedFor() throws Exception
    {
        assumeFalse(isMapped);
        boolean askWhole = RowKeysReader.askWholeTrie;
        try
        {
            // distinct tokens: no trie is written
            for (boolean hasClusterings : new boolean[]{ false, true })
            {
                Rows distinct = rowsOfPartitions(2000, hasClusterings);
                SegmentFiles files = write(distinct, hasClusterings);
                try (SegmentReader seg = new SegmentReader(files))
                {
                    assertThat(seg.head().entry(MetaWriter.WHOLE_KEYS)).isNull();
                    assertThat(seg.head().rowKeys.root).isEqualTo(-1);
                }
                assertPagesAreAskedFor(files, distinct, false);
            }
            // repeated tokens and large partitions: trie is written and asked for
            for (Rows rows : List.of(random(new Random(1), 2000, 5, 20, 300), random(new Random(2), 10, 500, 20, 300)))
            {
                SegmentFiles files = write(rows, true);
                try (SegmentReader seg = new SegmentReader(files))
                {
                    assertThat(seg.head().entry(MetaWriter.WHOLE_KEYS)).isNotNull();
                }
                for (boolean whole : new boolean[]{ false, true })
                {
                    RowKeysReader.askWholeTrie = whole;
                    assertPagesAreAskedFor(files, rows, true);
                }
            }
        }
        finally
        {
            RowKeysReader.askWholeTrie = askWhole;
        }
    }

    private interface LookUp
    {
        Object run(RowKeysReader.Cursor cursor) throws IOException;
    }

    private static LookUp randomLookUp(Random random, Rows rows)
    {
        int number = random.nextInt(rows.rows.size());
        Row row = rows.rows.get(number);
        switch (random.nextInt(7))
        {
            case 0:
                return cursor -> cursor.find(row.token, row.key, row.clustering);
            case 1:
                return cursor -> cursor.firstRowAfter(row.token, row.key, row.clustering);
            case 2:
                return cursor -> cursor.firstRowFrom(row.token);
            case 3:
                return cursor -> cursor.partitionDeletion(row.token, row.key);
            case 4:
                return cursor -> List.of(cursor.key(number), cursor.token(number));
            case 5:
                return cursor -> List.of(cursor.clustering(number), cursor.key(number));
            default:
                return cursor -> List.of(cursor.hash(number), cursor.timestamp(number));
        }
    }

    /**
     * A look-up can end at any page that it reads. The next ones with the same cursor find what a new cursor finds.
     */
    @Test
    public void testLookUpsThatEndAtEachPage() throws Exception
    {
        assumeFalse(isMapped);
        Random random = new Random(3);
        // one row for each token, large partitions with a trie, and pages of several chunks
        for (Rows rows : List.of(rowsOfPartitions(2000, true), random(random, 10, 500, 20, 300), random(random, 60, 5, 9000, 6000)))
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
                 RowKeysReader keys = open(write(rows, true)); RowKeysReader.Cursor cursor = keys.cursor())
            {
                int most = 0;
                for (int i = 0; i < 1000; i++)
                {
                    LookUp lookUp = randomLookUp(random, rows);
                    ChunkCache.instance.clear();
                    Object found = null;
                    int ends = 0;
                    while (found == null)
                    {
                        cursor.setWaiting(false);
                        try
                        {
                            found = lookUp.run(cursor);
                        }
                        catch (LoadedPages.NotLoadedException e)
                        {
                            ends++;
                            cursor.setWaiting(true);
                            if (random.nextBoolean())
                                assertSameAsNew(keys, cursor, randomLookUp(random, rows));
                            e.load();
                        }
                    }
                    cursor.setWaiting(true);
                    most = Math.max(most, ends);
                    try (RowKeysReader.Cursor another = keys.cursor())
                    {
                        assertThat(found).isEqualTo(lookUp.run(another));
                    }
                }
                assertThat(most).isGreaterThan(1);
            }
        }
    }

    private static void assertSameAsNew(RowKeysReader keys, RowKeysReader.Cursor cursor, LookUp lookUp) throws IOException
    {
        try (RowKeysReader.Cursor another = keys.cursor())
        {
            assertThat(lookUp.run(cursor)).isEqualTo(lookUp.run(another));
        }
    }

    private void assertPagesAreAskedFor(SegmentFiles files, Rows rows, boolean hasTrie) throws Exception
    {
        File meta = files.file(SegmentFiles.Component.META).toCanonical();
        File rowKeys = files.file(SegmentFiles.Component.ROW_KEYS).toCanonical();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             SegmentReader seg = new SegmentReader(files.forSearches());
             RowKeysReader keys = new RowKeysReader(seg);
             Prefetches prefetches = new Prefetches(); Prefetches closed = new Prefetches();
             RowKeysReader.Cursor cursor = keys.cursor(prefetches); RowKeysReader.Cursor other = keys.cursor(closed))
        {
            long fullAvailable = prefetches.available();
            int dirPages = (int) ((keys.bytesOfDirectory() + PageAware.PAGE_SIZE - 1) / PageAware.PAGE_SIZE);
            ChunkCache.instance.clear();
            keys.askForDirectory(prefetches);
            prefetches.start();
            Awaitility.await().untilAsserted(() -> assertThat(prefetches.available()).isEqualTo(fullAvailable));
            int dirAndChecksums = ChunkCache.instance.sizeOfFile(meta);
            assertThat(dirAndChecksums).isGreaterThanOrEqualTo(dirPages).isLessThanOrEqualTo(dirPages + 2);

            // Ask ahead and wait for all background prefetches (including whole-trie loads) before looking up
            int step = Math.max(1, rows.rows.size() / 50);
            for (int i = 0; i < rows.rows.size(); i += step)
            {
                Row row = rows.rows.get(i);
                cursor.askForPlace(row.token, row.key, row.clustering);
            }
            do
            {
                prefetches.start();
            }
            while (cursor.askForRestOfPlaces(steps -> {}));
            prefetches.start();
            Awaitility.await().untilAsserted(() -> assertThat(prefetches.available()).isEqualTo(fullAvailable));
            int metaBeforeFind = ChunkCache.instance.sizeOfFile(meta);
            int rkBeforeFind = ChunkCache.instance.sizeOfFile(rowKeys);
            if (hasTrie)
            {
                assertThat(metaBeforeFind).isGreaterThan(dirAndChecksums);
                SegmentHead.Entry trie = seg.head().entry(MetaWriter.WHOLE_KEYS);
                if (RowKeysReader.askWholeTrie && trie.length <= seg.meta().rebuffererFactory().prefetchSize())
                {
                    for (long pos = trie.place & -(long) PageAware.PAGE_SIZE; pos < trie.place + trie.length; pos += PageAware.PAGE_SIZE)
                        assertThat(seg.meta().rebuffererFactory().isLoaded(pos)).isTrue();
                }
            }
            for (int i = 0; i < rows.rows.size(); i += step)
            {
                Row row = rows.rows.get(i);
                assertThat(cursor.find(row.token, row.key, row.clustering)).isEqualTo(i);
            }
            assertThat(ChunkCache.instance.sizeOfFile(meta)).isEqualTo(metaBeforeFind);
            assertThat(ChunkCache.instance.sizeOfFile(rowKeys)).isEqualTo(rkBeforeFind);

            // Eviction and cancellation with a closed prefetcher
            closed.close();
            ChunkCache.instance.clear();
            Row first = rows.rows.get(0);
            // the entries of the pages are enough for a token
            other.askForPlace(first.token, null, null);
            assertThat(other.askForRestOfPlaces(steps -> {})).isFalse();
            ChunkCache.instance.clear();
            other.askForPlace(first.token, first.key, first.clustering);
            assertThatThrownBy(() -> other.askForRestOfPlaces(steps -> { throw new AbortedOperationException(); })).isInstanceOf(AbortedOperationException.class);
            for (int i = 0; i < rows.rows.size(); i += step)
            {
                Row row = rows.rows.get(i);
                other.askForPlace(row.token, row.key, row.clustering);
            }
            do
            {
                ChunkCache.instance.clear();
            }
            while (other.askForRestOfPlaces(steps -> {}));
            for (int i = 0; i < rows.rows.size(); i += step)
            {
                Row row = rows.rows.get(i);
                assertThat(other.find(row.token, row.key, row.clustering)).isEqualTo(i);
            }
        }
    }

    private static final AtomicInteger trieDamageRemaining = new AtomicInteger();
    private static final AtomicInteger trieDamageApplied = new AtomicInteger();
    private static volatile long trieTargetOffset;

    public static void corruptTrieRead(ByteBuffer buffer, long position)
    {
        long target = trieTargetOffset;
        if (position <= target && target < position + buffer.position() && trieDamageRemaining.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0)
        {
            int index = (int) (target - position);
            buffer.put(index, (byte) (buffer.get(index) ^ 1));
            trieDamageApplied.incrementAndGet();
        }
    }

    /**
     * A copy for a merge or comparison reads the trie with page checksums, retrying one damaged read and failing on persistent damage.
     */
    @Test
    public void testDamagedTrieReadOnCopy() throws Throwable
    {
        assumeFalse(isMapped);
        Rows rows = random(new Random(2), 10, 500, 20, 300);
        SegmentFiles files = write(rows, true);
        File meta = files.file(SegmentFiles.Component.META);
        Row row = rows.rows.get(rows.rows.size() / 2);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, false);
             SegmentReader segment = new SegmentReader(files.forSearches());
             RowKeysReader keys = new RowKeysReader(segment);
             RowKeysReader copy = keys.copyForMerge())
        {
            SegmentHead.Entry trie = segment.head().entry(MetaWriter.WHOLE_KEYS);
            assertThat(trie).isNotNull();
            trieTargetOffset = trie.place + segment.head().rowKeys.root;
            Injections.inject(Injections.newCustom("damage_trie")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("read").atExit())
                                        .add(ActionBuilder.newActionBuilder().conditions().when("$0.filePath().equals(" + Expression.quote(meta.path()) + ")")
                                                          .actions().doAction(WholeKeysTest.class.getName() + ".corruptTrieRead($1, $2)"))
                                        .build());
            try
            {
                // One damaged read of the trie page is caught by PageChecksums and retried
                ChunkCache.instance.clear();
                trieDamageRemaining.set(1);
                trieDamageApplied.set(0);
                try (RowKeysReader.Cursor cursor = copy.cursor())
                {
                    assertThat(cursor.find(row.token, row.key, row.clustering)).isEqualTo(rows.rows.size() / 2);
                }
                assertThat(trieDamageApplied.get()).isEqualTo(1);
                assertThat(segment.damage()).isNull();

                // Persistent damage to the trie page is reported as CorruptSSTableException
                ChunkCache.instance.clear();
                trieDamageRemaining.set(10);
                trieDamageApplied.set(0);
                try (RowKeysReader.Cursor cursor = copy.cursor())
                {
                    assertThatThrownBy(() -> cursor.find(row.token, row.key, row.clustering)).isInstanceOf(CorruptSSTableException.class);
                }
                assertThat(trieDamageApplied.get()).isGreaterThanOrEqualTo(2);
                assertThat(segment.damage()).isNotNull();
            }
            finally
            {
                Injections.deleteAll();
                trieDamageRemaining.set(0);
            }
        }
    }

    /**
     * A wait for a chunk can end without it, which is no reason to write the segment again.
     */
    @Test
    public void testChunksThatAreNotLoaded() throws Throwable
    {
        assumeFalse(isMapped);
        Rows rows = random(new Random(1), 40, 40, 20, 20);
        Row row = rows.rows.get(100);
        try (RowKeysReader keys = open(write(rows)); RowKeysReader.Cursor cursor = keys.cursor())
        {
            Injections.inject(Injections.newCustom("no_chunk")
                                        .add(InvokePointBuilder.newInvokePoint().onClass(ChunkCache.class).onMethod("load"))
                                        .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, Expression.quote("No chunk")))
                                        .build());
            try
            {
                assertThatThrownBy(() -> cursor.find(row.token, row.key, row.clustering)).isNotInstanceOf(CorruptSSTableException.class).hasMessage("No chunk");
            }
            finally
            {
                Injections.deleteAll();
            }
            assertThat(keys.damage()).isNull();
            assertThat(cursor.find(row.token, row.key, row.clustering)).isEqualTo(100);
        }
    }

    /**
     * A merge scan reads each 64 KiB chunk of RowKeys once instead of re-reading per 4 KiB page.
     */
    @Test
    public void testMergeScanReusesChunkBuffer() throws Throwable
    {
        assumeFalse(isMapped);
        Rows rows = rowsOfPartitions(4000, false);
        SegmentFiles files = write(rows, false);
        File file = files.file(SegmentFiles.Component.ROW_KEYS);
        long pages = file.length() / RowKeysPage.BYTES;
        assertThat(pages).isGreaterThan(20);
        Injections.Counter reads = Injections.newCounter("row_keys_merge_reads")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(ChannelProxy.class).onMethod("read"))
                                             .withLastActionBuilder(action -> action.conditions().when("$0.filePath().equals(" + Expression.quote(file.path()) + ")"))
                                             .build();
        Injections.inject(reads);
        try (RowKeysReader keys = open(files); RowKeysReader copy = keys.copyForMerge(); RowKeysReader.Cursor cursor = copy.cursor())
        {
            int count = 0;
            for (boolean hasRow = cursor.seek(Long.MIN_VALUE); hasRow; hasRow = cursor.advance())
            {
                cursor.key();
                count++;
            }
            assertThat(count).isEqualTo(rows.rows.size());
        }
        finally
        {
            Injections.deleteAll();
        }
        assertThat(reads.get()).isGreaterThan(0).isLessThanOrEqualTo((file.length() + 65_535) / 65_536);
    }

    /**
     * Plain table spanning several pages with repeated tokens at page edges, where page 0 ends with token 10 and
     * page 1 starts token 20 spanning more than two pages (building the trie).
     */
    @Test
    public void testPlainMultiPageSameTokenBoundary() throws Exception
    {
        Random random = new Random(7);
        Rows rows = new Rows();
        // With bitsOfTime = 0 (timeBytes = 0) and 48-byte keys, each row is 64 bytes so 63 rows fill page 0 (4,058 <= 4,096).
        // Row 63 (first row of token 20, key "b-...") triggers writePage() for page 0 and starts page 1.
        for (int i = 0; i < 63; i++)
            rows.add(10L, ByteBufferUtil.bytes(String.format("z-%04d-%s", i, "p".repeat(41))), RowKeysReader.NO_DELETION,
                     new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);
        // Pages 1..4: token 20 spanning >2 pages (forces the trie to be written and queried), with keys "b-..."
        for (int i = 0; i < 220; i++)
            rows.add(20L, ByteBufferUtil.bytes(String.format("b-%04d-%s", i, "q".repeat(41))), RowKeysReader.NO_DELETION,
                     new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);
        // Trailing page with token 30
        for (int i = 0; i < 40; i++)
            rows.add(30L, ByteBufferUtil.bytes(String.format("m-%04d-%s", i, "r".repeat(41))), RowKeysReader.NO_DELETION,
                     new ArrayList<>(List.of(ByteBufferUtil.EMPTY_BYTE_BUFFER)), random, 0);

        SegmentFiles files = write(rows, false);
        ByteBuffer emptyClusteringBytes = ByteBuffer.wrap(RowKey.bytesOf(Clustering.EMPTY, new ClusteringComparator()));
        assertThat(emptyClusteringBytes.hasRemaining()).isTrue();
        try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
        {
            assertSameRows(rows, keys, false);
            // Look-ups from both sides, ascending and descending, by key and by token, plus encoded empty clustering bytes
            // for tables without clustering columns.
            for (int i = 0; i < rows.rows.size(); i++)
            {
                Row row = rows.rows.get(i);
                assertPlaces(rows, cursor, row);
                assertThat(cursor.find(row.token, row.key, emptyClusteringBytes)).isEqualTo(i);
                assertThat(cursor.firstRowFrom(row.token, row.key, emptyClusteringBytes)).isEqualTo(i);
                assertThat(cursor.firstRowAfter(row.token, row.key, emptyClusteringBytes)).isEqualTo(i + 1);
            }
            for (int i = rows.rows.size() - 1; i >= 0; i--)
            {
                Row row = rows.rows.get(i);
                assertPlaces(rows, cursor, row);
                assertThat(cursor.find(row.token, row.key, emptyClusteringBytes)).isEqualTo(i);
            }
            for (long token : new long[]{ 9L, 10L, 15L, 20L, 25L, 30L, 31L })
            {
                assertPlaces(rows, cursor, new Place(token, ByteBufferUtil.bytes("a-0000"), ByteBufferUtil.EMPTY_BYTE_BUFFER));
                assertPlaces(rows, cursor, new Place(token, ByteBufferUtil.bytes("b-0100-"), ByteBufferUtil.EMPTY_BYTE_BUFFER));
                assertPlaces(rows, cursor, new Place(token, ByteBufferUtil.bytes("z-9999-"), ByteBufferUtil.EMPTY_BYTE_BUFFER));
            }
        }
        if (!isMapped)
        {
            // A look-up for a key under token 20 before page 1's first key ("b-...") must land on page 1 via the trie,
            // not fall back to page 0 because page 0's lastOfPage got token 20 instead of token 10.
            File rowKeysFile = files.file(SegmentFiles.Component.ROW_KEYS).toCanonical();
            Row firstOfToken20 = rows.rows.get(63);
            ChunkCache.instance.clear();
            try (RowKeysReader keys = open(files); RowKeysReader.Cursor cursor = keys.cursor())
            {
                assertThat(cursor.firstRowFrom(20L, ByteBufferUtil.bytes("a-0000"), null)).isEqualTo(63);
                assertThat(ChunkCache.instance.sizeOfFile(rowKeysFile)).isEqualTo(1);
                assertThat(cursor.find(firstOfToken20.token, firstOfToken20.key)).isEqualTo(63);
                assertThat(ChunkCache.instance.sizeOfFile(rowKeysFile)).isEqualTo(1);
            }
        }
        ChunksInUse.assertNone();
    }

    private static int countPartitions(RowKeysReader keys) throws IOException
    {
        int count = 0;
        try (RowKeysReader.Partitions cursor = keys.partitions())
        {
            while (cursor.advance())
                count++;
        }
        return count;
    }
}
