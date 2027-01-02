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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.index.sai.disk.json.RowKeysReader.NO_DELETION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The deletions of ranges in a segment, compared with a list of them in memory.
 */
@RunWith(Parameterized.class)
public class DeletionsTest
{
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

    private static final class Deletion
    {
        private final long token;
        private final ByteBuffer key;
        private final ByteBuffer start;
        private final ByteBuffer end;
        private final long time;

        private Deletion(long token, ByteBuffer key, ByteBuffer start, ByteBuffer end, long time)
        {
            this.token = token;
            this.key = key;
            this.start = start;
            this.end = end;
            this.time = time;
        }

        private boolean has(long token, ByteBuffer key, ByteBuffer clustering)
        {
            return this.token == token && this.key.equals(key) && ByteBufferUtil.compareUnsigned(start, clustering) < 0 && ByteBufferUtil.compareUnsigned(clustering, end) < 0;
        }

        @Override
        public String toString()
        {
            return token + " " + ByteBufferUtil.bytesToHex(key) + ' ' + ByteBufferUtil.bytesToHex(start) + " to " + ByteBufferUtil.bytesToHex(end) + " at " + time;
        }
    }

    /** Bounds have even numbers, and rows odd ones. */
    private static ByteBuffer place(int number, int length)
    {
        return ByteBufferUtil.bytes(String.format("%0" + length + "d", number));
    }

    private DeletionsReader open(SegmentFiles files) throws IOException
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            return new DeletionsReader(segment);
        }
    }

    private interface Writes
    {
        void writeTo(DeletionsWriter writer) throws IOException;
    }

    private SegmentFiles write(Writes writes) throws IOException
    {
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        try (RowKeysWriter rows = new RowKeysWriter(files, true); DeletionsWriter writer = new DeletionsWriter(files))
        {
            writes.writeTo(writer);
            rows.finish();
            writer.finish();
        }
        try (SegmentWriter segment = new SegmentWriter(files, 0, 4096))
        {
            segment.finish();
        }
        return files;
    }

    private static List<String> all(DeletionsReader reader) throws IOException
    {
        List<String> all = new ArrayList<>();
        reader.forEach((token, key, start, end, time) -> all.add(new Deletion(token, key, start, end, time).toString()));
        return all;
    }

    private void check(Random random, int partitions, int maxBounds, int length) throws IOException
    {
        List<Deletion> expected = new ArrayList<>();
        TreeSet<Long> tokens = new TreeSet<>();
        for (int i = 0; i < partitions; i++)
            tokens.add(random.nextLong() >> random.nextInt(60));
        SegmentFiles files = write(writer -> {
            for (long token : tokens)
            {
                // some partitions have the same token
                for (int keys = random.nextInt(3), i = 0; i <= keys; i++)
                {
                    ByteBuffer key = ByteBufferUtil.bytes("key" + i);
                    int bounds = 2 + random.nextInt(maxBounds);
                    writer.startPartition(token, key);
                    long open = NO_DELETION;
                    ByteBuffer start = null;
                    for (int bound = 1; bound <= bounds || open != NO_DELETION; bound++)
                    {
                        ByteBuffer place = place(2 * bound, length);
                        long next = bound < bounds && (open == NO_DELETION || random.nextBoolean()) ? random.nextInt(1000) - 500 : NO_DELETION;
                        if (open == NO_DELETION && next == NO_DELETION)
                            continue;
                        writer.add(place, open, next);
                        if (open != NO_DELETION)
                            expected.add(new Deletion(token, key, start, place, open));
                        open = next;
                        start = place;
                    }
                }
            }
        });
        try (DeletionsReader reader = open(files); DeletionsReader.Cursor cursor = reader.cursor())
        {
            assertThat(reader.isEmpty()).isFalse();
            assertThat(reader.ranges()).isEqualTo(expected.size());
            assertThat(reader.oldest()).isEqualTo(expected.stream().mapToLong(deletion -> deletion.time).min().getAsLong());
            assertThat(reader.newest()).isEqualTo(expected.stream().mapToLong(deletion -> deletion.time).max().getAsLong());
            List<String> all = new ArrayList<>();
            expected.forEach(deletion -> all.add(deletion.toString()));
            assertThat(all(reader)).isEqualTo(all);
            for (int i = 0; i < 300; i++)
            {
                Deletion near = expected.get(random.nextInt(expected.size()));
                long token = random.nextInt(10) == 0 ? near.token + random.nextInt(3) - 1 : near.token;
                ByteBuffer key = random.nextInt(10) == 0 ? ByteBufferUtil.bytes("key" + random.nextInt(4)) : near.key;
                ByteBuffer row = place(2 * random.nextInt(maxBounds + 2) + 1, length);
                long time = NO_DELETION;
                for (Deletion deletion : expected)
                {
                    if (deletion.has(token, key, row))
                        time = Math.max(time, deletion.time);
                }
                assertThat(cursor.timeAt(token, key, row)).isEqualTo(time);
            }
        }
    }

    @Test
    public void testRandomDeletions() throws IOException
    {
        for (int seed = 0; seed < 30; seed++)
            check(new Random(seed), 1 + seed, 1 + seed % 7, 8);
    }

    /**
     * The bounds of one partition are in more than two pages, so that a tree finds them.
     */
    @Test
    public void testManyBoundsInAPartition() throws IOException
    {
        for (int seed = 0; seed < 4; seed++)
            check(new Random(seed), 2, 3000, 20);
    }

    @Test
    public void testDeletionsOfPartitions() throws IOException
    {
        SegmentFiles files = write(writer -> {
            writer.addPartition(7);
            writer.addPartition(-3);
        });
        try (DeletionsReader reader = open(files))
        {
            assertThat(reader.isEmpty()).isFalse();
            assertThat(reader.ranges()).isZero();
            assertThat(reader.oldest()).isEqualTo(-3);
            assertThat(reader.newest()).isEqualTo(7);
            assertThat(all(reader)).isEmpty();
        }
    }

    @Test
    public void testDamagedPages() throws IOException
    {
        SegmentFiles files = write(writer -> {
            writer.startPartition(5, ByteBufferUtil.bytes("key"));
            for (int range = 0; range < 3000; range++)
            {
                writer.add(place(4 * range, 20), NO_DELETION, range);
                writer.add(place(4 * range + 2, 20), range, NO_DELETION);
            }
        });
        File meta = files.file(SegmentFiles.Component.META);
        byte[] bytes = Files.readAllBytes(meta.toPath());
        for (String part : new String[]{ MetaWriter.DELETIONS, MetaWriter.PAGES_OF_DELETIONS, MetaWriter.KEYS_OF_DELETIONS })
        {
            try (SegmentReader segment = new SegmentReader(files))
            {
                byte[] damaged = bytes.clone();
                damaged[(int) segment.head().entry(part).place + 9] ^= 64;
                Files.write(meta.toPath(), damaged);
            }
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
                 SegmentReader segment = new SegmentReader(files.forSearches());
                 DeletionsReader reader = new DeletionsReader(segment);
                 DeletionsReader.Cursor cursor = reader.cursor())
            {
                assertThatThrownBy(() -> {
                    cursor.timeAt(5, ByteBufferUtil.bytes("key"), place(1, 20));
                    all(reader);
                }).as(part).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(meta.name());
                assertThat(segment.damage()).as(part).isNotNull();
            }
            Files.write(meta.toPath(), bytes);
        }
    }

    /**
     * As of a later version whose contents this one would take for something else.
     */
    @Test
    public void testUnknownFlags() throws IOException
    {
        SegmentFiles files = write(writer -> {});
        File meta = files.file(SegmentFiles.Component.META);
        byte[] bytes = Files.readAllBytes(meta.toPath());
        try (SegmentReader segment = new SegmentReader(files))
        {
            SegmentHead head = segment.head();
            head.flags = 1;
            ByteBuffer changed = head.write(bytes.length);
            changed.get(bytes, 0, changed.remaining());
        }
        Files.write(meta.toPath(), bytes);
        assertThatThrownBy(() -> new SegmentReader(files)).hasCauseInstanceOf(OtherVersionException.class).hasStackTraceContaining("Unknown flags 1");
    }

    @Test
    public void testNoDeletions() throws IOException
    {
        try (DeletionsReader reader = open(write(writer -> {})); DeletionsReader.Cursor cursor = reader.cursor())
        {
            assertThat(reader.isEmpty()).isTrue();
            assertThat(reader.ranges()).isZero();
            assertThat(all(reader)).isEmpty();
            assertThat(cursor.timeAt(1, ByteBufferUtil.bytes("key"), place(1, 8))).isEqualTo(NO_DELETION);
        }
    }
}
