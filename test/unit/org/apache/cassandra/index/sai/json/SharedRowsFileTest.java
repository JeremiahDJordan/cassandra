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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        long bytes = 0;
        for (int i = 0; i < all.length; i++)
        {
            File file = write(all[i], "segment " + i, "other");
            try (SharedRowsFile saved = new SharedRowsFile(file, true))
            {
                assertThat(saved.names()).containsExactly("segment " + i, "other");
                assertThat(saved.count()).isEqualTo(all[i].cardinality());
                assertSame(all[i], saved, random);
                // two at the same time
                try (SharedRowsFile.Rows left = saved.open(); SharedRowsFile.Rows right = saved.open())
                {
                    for (int row = 0; row < ROWS; row += ROWS / 1000)
                        assertThat(left.firstFrom(row)).isEqualTo(right.firstFrom(row));
                }
            }
            bytes += file.length();
        }
        // a full list takes next to nothing
        assertThat(bytes).isLessThan(ROWS / 2);
    }

    @Test
    public void testFileWithoutEnd() throws IOException
    {
        File file = new File(newDataFile());
        try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
        {
            writer.add(1);
        }
        assertThatThrownBy(() -> new SharedRowsFile(file, true)).isInstanceOf(IOException.class).hasMessageContaining(file.toString());
    }

    @Test
    public void testDamage() throws IOException
    {
        File file = write(some(new Random(1), 0.1), "segment", "other");
        byte[] content = Files.readAllBytes(file.toPath());
        content[content.length / 2] ^= 1;
        File damaged = new File(newDataFile());
        Files.write(damaged.toPath(), content);
        assertThatThrownBy(() -> new SharedRowsFile(damaged, true)).isInstanceOf(IOException.class).hasMessageContaining(damaged.toString());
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

    private static File write(FixedBitSet rows, String... names) throws IOException
    {
        File file = new File(newDataFile());
        try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
        {
            DocIdSetIterator all = new BitSetIterator(rows, 0);
            for (int row = all.nextDoc(); row != DocIdSetIterator.NO_MORE_DOCS; row = all.nextDoc())
                writer.add(row);
            writer.finish(Arrays.asList(names));
        }
        return file;
    }

    private static void assertSame(FixedBitSet expected, SharedRowsFile saved, Random random) throws IOException
    {
        try (SharedRowsFile.Rows rows = saved.open())
        {
            int next = -1;
            for (int row = rows.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = rows.firstFrom(row + 1))
            {
                next = expected.nextSetBit(next + 1);
                if (row != next)
                    assertThat(row).isEqualTo(next);
            }
            assertThat(next + 1 < ROWS ? expected.nextSetBit(next + 1) : DocIdSetIterator.NO_MORE_DOCS).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
        }
        try (SharedRowsFile.Rows rows = saved.open())
        {
            for (int row = random.nextInt(100); row < ROWS; row += 1 + random.nextInt(20_000))
                assertThat(rows.firstFrom(row)).isEqualTo(expected.nextSetBit(row));
        }
    }
}
