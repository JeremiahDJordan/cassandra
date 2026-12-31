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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CompressedJsonIndexTest extends JsonIndexTester
{
    @Override
    protected String indexOptions()
    {
        return "{'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}";
    }

    @Test
    public void testRandomWritesAndQueries()
    {
        checkRandomWritesAndQueries();
    }

    @Test
    public void testOptions()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        // as CREATE TABLE refuses it
        assertRefused("{\"class\": \"FooCompressor\"}", "Could not create Compression for type org.apache.cassandra.io.compress.FooCompressor");
        assertRefused("{\"class\": \"LZ4Compressor\", \"foo\": 1}", "Unknown compression options foo");
        assertRefused("{\"class\": \"LZ4Compressor\", \"chunk_length_in_kb\": 5}", "chunk_length_in_kb must be a power of 2");
        assertRefused("{\"chunk_length_in_kb\": 4}", "Missing sub-option 'class'");
        assertRefused("LZ4Compressor", "The option compression isn't a JSON object");
        assertRefused("null", "The option compression isn't a JSON object");
        assertRefused("{\"class\": null}", "The option compression isn't a JSON object");
        assertRefused("{\"class\": \"LZ4Compressor\", \"chunk_length_in_kb\": 64}", "chunk_length_in_kb of a JSON index can't be greater than 32");
        assertRefused("{\"class\": \"Encryptor\"}", "The compression of a JSON index can't encrypt");
        assertRefused("{\"class\": \"Encryptor\", \"min_compress_ratio\": 0}", "The compression of a JSON index can't encrypt");
    }

    private void assertRefused(String compression, String message)
    {
        assertThatThrownBy(() -> createIndex(statement(compression))).as(compression).hasStackTraceContaining("Exception: " + message);
    }

    private String statement(String compression)
    {
        return "CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'compression': '" + compression + "'}";
    }

    @Test
    public void testCompactionMakesTheSegmentOfTheRows() throws Exception
    {
        withFlushCompression(Config.FlushCompression.table, this::checkCompactionMakesTheSegmentOfTheRows);
    }

    /**
     * A rebuild has the compressor of the index, and a flush can have another one.
     */
    private static void withFlushCompression(Config.FlushCompression compression, ThrowingRunnable test) throws Exception
    {
        Config.FlushCompression before = DatabaseDescriptor.getFlushCompression();
        DatabaseDescriptor.setFlushCompression(compression);
        try
        {
            test.run();
        }
        finally
        {
            DatabaseDescriptor.setFlushCompression(before);
        }
    }

    @Test
    public void testFlushCompressions() throws Exception
    {
        for (Config.FlushCompression compression : Config.FlushCompression.values())
            withFlushCompression(compression, () -> flushAndCompact(compression));
    }

    private void flushAndCompact(Config.FlushCompression compression)
    {
        createTableWithIndex();
        for (int sstable = 0; sstable < 2; sstable++)
        {
            for (int i = 0; i < 300; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + sstable + i, "{\"price\": " + i + '}');
            flush();
        }
        Query query = new Query("{\"price\": {\"$lt\": 10}}", new SortOrder("price", true), 0);
        assertThat(select(query, 7)).as(compression.toString()).hasSize(20);
        assertCompressor(compressorOfFlush(compression), 2);
        compact();
        assertCompressor("ZstdCompressor", 1);
        assertThat(select(query, 7)).as(compression + ", compacted").hasSize(20);
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    private static String compressorOfFlush(Config.FlushCompression compression)
    {
        switch (compression)
        {
            case none:
                return "NoopCompressor";
            case fast:
                return "LZ4Compressor";
            case adaptive:
                return "AdaptiveCompressor";
            default:
                return "ZstdCompressor";
        }
    }

    private void assertCompressor(String expected, int segments)
    {
        List<File> files = files("+JsonMeta.db");
        assertThat(files).hasSize(segments);
        for (File file : files)
            assertThat(new String(bytes(file), StandardCharsets.ISO_8859_1)).contains("compress." + expected);
    }

    private List<File> filesOfKeys()
    {
        return files("+Keys.db");
    }

    private List<File> files(String end)
    {
        List<File> files = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (Component component : sstable.components())
            {
                if (component.name().endsWith(end))
                    files.add(sstable.descriptor.fileFor(component));
            }
        }
        return files;
    }

    @Test
    public void testSizes()
    {
        long none = bytesOfKeys("{\"enabled\": false}");
        long lz4 = bytesOfKeys("{\"class\": \"LZ4Compressor\"}");
        long zstd = bytesOfKeys("{\"class\": \"ZstdCompressor\"}");
        assertThat(lz4).isLessThan(none);
        assertThat(zstd).isLessThan(none);
    }

    /**
     * @return the size after a compaction, as a flush can take another compressor
     */
    private long bytesOfKeys(String compression)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        createIndex(statement(compression));
        for (int i = 0; i < 2000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"path\": \"/var/lib/cassandra/data/ks/table-" + i * 7919 % 2000 + "/nb-" + i + "-big-Data.db\"}");
        flush();
        compact();
        long bytes = 0;
        for (File file : filesOfKeys())
            bytes += file.length();
        return bytes;
    }
}
