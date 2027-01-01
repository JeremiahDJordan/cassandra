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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.fail;

/**
 * Reads the key files of an SSTable and the document lengths of a column after single bytes were changed.
 */
public class FormatJADamagedFilesTest extends SAITester
{
    /** A row for each byte of the first page of document lengths, except for the header and footer. */
    private static final int ROWS_OF_ONE_PAGE = PageAware.PAGE_SIZE - 7 - 16;

    @Before
    public void selectJA()
    {
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
    }

    @Test
    public void testOneRow() throws Throwable
    {
        testDamage("k int PRIMARY KEY", 1, 1);
        testDamage("k int, c int, PRIMARY KEY (k, c)", 1, 1);
    }

    @Test
    public void testSkinnyTable() throws Throwable
    {
        testDamage("k int PRIMARY KEY", ROWS_OF_ONE_PAGE, 1);
        testDamage("k int PRIMARY KEY", ROWS_OF_ONE_PAGE + 1, 1);
    }

    @Test
    public void testWideTable() throws Throwable
    {
        testDamage("k int, c int, PRIMARY KEY (k, c)", ROWS_OF_ONE_PAGE + 1, 1);
    }

    @Test
    public void testSeveralSegments() throws Throwable
    {
        testDamage("k int PRIMARY KEY", ROWS_OF_ONE_PAGE, 3);
        testDamage("k int, c int, PRIMARY KEY (k, c)", ROWS_OF_ONE_PAGE, 3);
    }

    @Test
    public void testChecksumsOfAnotherBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text)");
        disableCompaction();
        String index = createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (k, body) VALUES (1, 'red')");
        flush();
        execute("INSERT INTO %s (k, body) VALUES (2, 'blue green blue')");
        flush();

        IndexContext context = getIndexContext(index);
        List<IndexDescriptor> builds = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            builds.add(IndexDescriptor.load(sstable, Collections.singleton(context)));
        assertThat(builds).hasSize(2);

        assertChecksumsOfAnotherBuildRefused(builds.get(0).perSSTableComponents(), builds.get(1).perSSTableComponents(),
                                             IndexComponentType.GROUP_PAGE_CHECKSUMS, IndexComponentType.ROW_TO_TOKEN, IndexComponentType.PARTITION_KEY_BLOCKS);
        assertChecksumsOfAnotherBuildRefused(builds.get(0).perIndexComponents(context), builds.get(1).perIndexComponents(context),
                                             IndexComponentType.PAGE_CHECKSUMS, IndexComponentType.DOC_LENGTHS);
    }

    private static void assertChecksumsOfAnotherBuildRefused(IndexComponents.ForRead components, IndexComponents.ForRead others,
                                                             IndexComponentType checksums, IndexComponentType... files) throws Exception
    {
        assertThat(components.isValid(true, c -> {})).isTrue();
        IndexComponent.ForRead component = components.get(checksums);
        byte[] bytes = Files.readAllBytes(component.file().toPath());
        byte[] ofOther = Files.readAllBytes(others.get(checksums).file().toPath());
        assertThat(ofOther).hasSameSizeAs(bytes).isNotEqualTo(bytes);
        write(component, 0, ofOther);
        try
        {
            V10OnDiskFormat.instance.validateIndexComponent(component, true);
            for (IndexComponentType file : files)
                assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(components.get(file), true)).as("%s", file).isInstanceOf(UncheckedIOException.class);
            assertThat(components.isValid(true, c -> {})).isFalse();
        }
        finally
        {
            write(component, 0, bytes);
        }
        assertThat(components.isValid(true, c -> {})).isTrue();
    }

    private void testDamage(String columns, int rows, int segments) throws Throwable
    {
        boolean hasClustering = columns.contains("c int");
        createTable("CREATE TABLE %s (body text, " + columns + ')');
        disableCompaction();
        String index = createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < rows; i++)
        {
            String body = "word ".repeat(1 + i % 7);
            if (hasClustering)
                execute("INSERT INTO %s (k, c, body) VALUES (?, ?, ?)", i / 10, i % 10, body);
            else
                execute("INSERT INTO %s (k, body) VALUES (?, ?)", i, body);
        }
        flush();
        if (segments > 1)
        {
            SegmentBuilder.updateLastValidSegmentRowId(rows / segments);
            rebuildIndexes(index);
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
        }

        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        IndexContext context = getIndexContext(index);
        IndexDescriptor descriptor = IndexDescriptor.load(sstable, Collections.singleton(context));

        IndexComponents.ForRead ofSSTable = descriptor.perSSTableComponents();
        List<Object> keys = readKeys(ofSSTable, sstable);
        assertThat(keys).hasSize(3 * rows);
        for (IndexComponentType type : V10OnDiskFormat.instance.perSSTableComponentTypes(hasClustering))
        {
            if (type != IndexComponentType.GROUP_COMPLETION_MARKER)
                damageEachPage(ofSSTable.get(type), () -> readKeys(ofSSTable, sstable), keys);
        }

        IndexComponents.ForRead ofColumn = descriptor.perIndexComponents(context);
        List<Object> lengths = readDocLengths(ofColumn, segments);
        assertThat(lengths).hasSize(rows);
        for (IndexComponentType type : List.of(IndexComponentType.DOC_LENGTHS, IndexComponentType.PAGE_CHECKSUMS))
            damageEachPage(ofColumn.get(type), () -> readDocLengths(ofColumn, segments), lengths);
        if (segments == 1)
            assertThat(ofColumn.get(IndexComponentType.DOC_LENGTHS).file().length()).isEqualTo(rows + PageAware.PAGE_SIZE - ROWS_OF_ONE_PAGE);
    }

    private interface Read
    {
        List<Object> run() throws Exception;
    }

    private static List<Object> readKeys(IndexComponents.ForRead components, SSTableReader sstable) throws Exception
    {
        PrimaryKey.Factory keyFactory = V10OnDiskFormat.instance.newPrimaryKeyFactory(sstable.metadata().comparator);
        List<Object> read = new ArrayList<>();
        try (PrimaryKeyMap.Factory mapFactory = V10OnDiskFormat.instance.newPrimaryKeyMapFactory(components, keyFactory, sstable);
             PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap();
             PrimaryKeyMap lookUps = mapFactory.newPerSSTablePrimaryKeyMap())
        {
            for (long row = 0; row < mapFactory.count(); row++)
            {
                PrimaryKey key = map.primaryKeyFromRowId(row).loadDeferred();
                read.add(key.partitionKey());
                read.add(key.clustering());
                read.add(lookUps.exactRowIdOrInvertedCeiling(key));
            }
        }
        return read;
    }

    private static List<Object> readDocLengths(IndexComponents.ForRead components, int segments) throws Exception
    {
        List<Object> read = new ArrayList<>();
        MetadataSource source = MetadataSource.loadMetadata(components);
        List<SegmentMetadata> metadatas = SegmentMetadata.loadForTesting(source, components.context());
        assertThat(metadatas.size()).isGreaterThanOrEqualTo(segments);
        try (PerIndexFiles files = new PerIndexFiles(components, source);
             FileHandle file = files.docLengths())
        {
            for (SegmentMetadata metadata : metadatas)
            {
                try (DocLengthsReader reader = new DocLengthsReader(file, metadata.componentMetadatas.get(IndexComponentType.DOC_LENGTHS), Version.JA))
                {
                    for (int row = 0; row < metadata.numRows; row++)
                        read.add(reader.get(row));
                }
            }
        }
        return read;
    }

    /**
     * Changes the first and last byte of each page, one in between, and those of the footer, one after the other.
     */
    private static void damageEachPage(IndexComponent.ForRead component, Read read, List<Object> expected) throws Exception
    {
        byte[] bytes = Files.readAllBytes(component.file().toPath());
        TreeSet<Integer> positions = new TreeSet<>();
        for (int page = 0; page < bytes.length; page += PageAware.PAGE_SIZE)
        {
            int length = Math.min(PageAware.PAGE_SIZE, bytes.length - page);
            positions.addAll(Arrays.asList(page, page + length / 2, page + length - 1));
        }
        for (int i = Math.max(0, bytes.length - 16); i < bytes.length; i++)
            positions.add(i);

        for (int position : positions)
        {
            write(component, position, new byte[]{ (byte) (bytes[position] ^ 0x10) });
            try
            {
                List<Object> actual = null;
                try
                {
                    actual = read.run();
                }
                catch (Exception e)
                {
                    // refused
                }
                if (actual != null && !actual.equals(expected))
                    fail("Wrong values with byte " + position + " of " + component + " changed");
                assertThat(actual != null && position == 0).as("%s without its first byte", component).isFalse();
                assertThatThrownBy(() -> V10OnDiskFormat.instance.validateIndexComponent(component, true)).as("byte %s of %s", position, component).isInstanceOf(Exception.class);
            }
            finally
            {
                write(component, position, new byte[]{ bytes[position] });
            }
        }
        V10OnDiskFormat.instance.validateIndexComponent(component, true);
        V10OnDiskFormat.instance.validateIndexComponent(component, false);
        assertThat(read.run()).isEqualTo(expected);
    }

    /**
     * In place, as the file is mapped.
     */
    private static void write(IndexComponent component, long position, byte[] bytes) throws IOException
    {
        try (FileChannel channel = FileChannel.open(component.file().toPath(), StandardOpenOption.WRITE))
        {
            channel.write(ByteBuffer.wrap(bytes), position);
        }
    }
}
