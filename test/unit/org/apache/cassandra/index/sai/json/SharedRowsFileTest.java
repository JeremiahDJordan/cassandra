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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.zip.CRC32;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.disk.json.OtherVersionException;
import org.apache.cassandra.io.util.File;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

public class SharedRowsFileTest
{
    private static final int ROWS = 2_500_000;

    @BeforeClass
    public static void readConfiguration()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testLists() throws IOException
    {
        Random random = new Random(7);
        FixedBitSet[] lists = { some(random, 0), some(random, 1e-5), some(random, 0.01), some(random, 0.5), some(random, 1) };
        // full blocks between empty ones, over the end of a section
        FixedBitSet runs = new FixedBitSet(ROWS);
        runs.set(1_000_000, 1_200_000);

        FixedBitSet[] all = Arrays.copyOf(lists, lists.length + 1);
        all[lists.length] = runs;
        File file = write(all);
        try (SharedRowsFile saved = new SharedRowsFile(file, true))
        {
            assertThat(saved.lists()).hasSize(all.length);
            for (int i = 0; i < all.length; i++)
            {
                SharedRowsFile.RowsOfSegment list = saved.lists().get(i);
                assertThat(list.names()).containsExactly("segment " + i, "other");
                assertThat(list.count()).isEqualTo(all[i].cardinality());
                assertSame(all[i], i, list, random);
                assertPlaces(all[i], list, random);
                // two at the same time
                try (SharedRowsFile.Rows left = list.open(); SharedRowsFile.Rows right = list.open())
                {
                    for (int row = 0; row < ROWS; row += ROWS / 1000)
                        assertThat(left.firstFrom(row)).isEqualTo(right.firstFrom(row));
                }
            }
        }
        // a full list takes next to nothing
        assertThat(file.length()).isLessThan(ROWS);
    }

    @Test
    public void testFileWithoutEnd() throws IOException
    {
        File file = new File(newDataFile());
        try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
        {
            writer.add(1, false);
            writer.endList(List.of("segment", "other"));
        }
        assertThatThrownBy(() -> new SharedRowsFile(file, true)).isInstanceOf(IOException.class).hasMessageContaining(file.toString());
    }

    @Test
    public void testDamage() throws IOException
    {
        File file = write(some(new Random(1), 0.1));
        byte[] content = Files.readAllBytes(file.toPath());
        content[content.length / 2] ^= 1;
        File damaged = new File(newDataFile());
        Files.write(damaged.toPath(), content);
        assertThatThrownBy(() -> new SharedRowsFile(damaged, true)).isInstanceOf(IOException.class).hasMessageContaining(damaged.toString());
    }

    @Test
    public void testOtherVersion() throws IOException
    {
        ByteBuffer content = ByteBuffer.wrap(Files.readAllBytes(write(some(new Random(1), 0.1)).toPath())).order(ByteOrder.LITTLE_ENDIAN);
        int end = content.capacity() - Long.BYTES;
        content.putInt(end - Integer.BYTES, content.getInt(end - Integer.BYTES) - 1);
        CRC32 checksum = new CRC32();
        checksum.update(content.array(), 0, end);
        content.putLong(end, checksum.getValue());
        File other = new File(newDataFile());
        Files.write(other.toPath(), content.array());
        assertThatThrownBy(() -> new SharedRowsFile(other, true)).isInstanceOf(OtherVersionException.class).hasMessageContaining(other.toString());
    }

    private static Path newDataFile() throws IOException
    {
        return Files.createTempDirectory("shared-rows").resolve("rows.db");
    }

    private static FixedBitSet some(Random random, double part)
    {
        FixedBitSet rows = new FixedBitSet(ROWS);
        for (int row = 0; row < ROWS; row++)
        {
            if (random.nextDouble() < part)
                rows.set(row);
        }
        return rows;
    }

    /**
     * @param kind in each section none of the rows, all of them or some
     */
    private static boolean isOlder(int row, int kind)
    {
        int ofSection = ((row >>> 20) + kind) % 3;
        return ofSection == 1 || ofSection == 2 && row % 7 < 3;
    }

    private static File write(FixedBitSet... lists) throws IOException
    {
        File file = new File(newDataFile());
        try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
        {
            for (int i = 0; i < lists.length; i++)
            {
                DocIdSetIterator all = new BitSetIterator(lists[i], 0);
                for (int row = all.nextDoc(); row != DocIdSetIterator.NO_MORE_DOCS; row = all.nextDoc())
                    writer.add(row, isOlder(row, i));
                writer.endList(List.of("segment " + i, "other"));
            }
            writer.finish();
        }
        return file;
    }

    /**
     * Goes to rows in any order, and by their place in the list.
     */
    private static void assertPlaces(FixedBitSet expected, SharedRowsFile.RowsOfSegment saved, Random random) throws IOException
    {
        int[] rows = new int[saved.count()];
        int size = 0;
        DocIdSetIterator all = new BitSetIterator(expected, 0);
        for (int row = all.nextDoc(); row != DocIdSetIterator.NO_MORE_DOCS; row = all.nextDoc())
            rows[size++] = row;
        try (SharedRowsFile.Rows list = saved.open())
        {
            assertThat(list.goTo(size)).isFalse();
            for (int i = 0; i < 1000; i++)
            {
                int row = random.nextInt(ROWS);
                assertThat(list.firstFrom(row)).isEqualTo(expected.nextSetBit(row));
                if (size == 0)
                    continue;
                int place = random.nextInt(size);
                assertThat(list.goTo(place)).isTrue();
                assertThat(list.place()).isEqualTo(place);
                assertThat(list.rows[list.position]).isEqualTo(rows[place]);
            }
        }
    }

    private static void assertSame(FixedBitSet expected, int kindOfOlder, SharedRowsFile.RowsOfSegment saved, Random random) throws IOException
    {
        try (SharedRowsFile.Rows rows = saved.open())
        {
            int next = -1;
            for (int row = rows.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = rows.firstFrom(row + 1))
            {
                next = expected.nextSetBit(next + 1);
                if (row != next || rows.isOlder() != isOlder(row, kindOfOlder))
                    fail("Row " + row + " in place of " + next + ", older: " + rows.isOlder());
            }
            assertThat(next + 1 < ROWS ? expected.nextSetBit(next + 1) : DocIdSetIterator.NO_MORE_DOCS).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
        }
        try (SharedRowsFile.Rows rows = saved.open())
        {
            for (int row = random.nextInt(100); row < ROWS; row += 1 + random.nextInt(20_000))
            {
                int found = rows.firstFrom(row);
                assertThat(found).isEqualTo(expected.nextSetBit(row));
                if (found != DocIdSetIterator.NO_MORE_DOCS)
                    assertThat(rows.isOlder()).isEqualTo(isOlder(found, kindOfOlder));
            }
        }
    }
}
