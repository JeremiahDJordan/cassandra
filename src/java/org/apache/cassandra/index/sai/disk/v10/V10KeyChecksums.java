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
package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.PageChecksumsOutput;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.lucene.index.CorruptIndexException;

/**
 * The {@link PageChecksums} of the key files of an SSTable. {@link IndexComponentType#GROUP_PAGE_CHECKSUMS} has those of
 * all these files, one file after the other, and {@link IndexComponentType#GROUP_META} the lengths of the files. They are
 * read into memory once, so that no look-up of a key waits for them.
 */
final class V10KeyChecksums
{
    private static final String META_NAME = "KeyPageChecksums";

    /** In the order of their checksums. */
    private static final IndexComponentType[] KEY_FILES = { IndexComponentType.ROW_TO_TOKEN,
                                                            IndexComponentType.PARTITION_TO_TOKEN,
                                                            IndexComponentType.ROW_TO_PARTITION,
                                                            IndexComponentType.PARTITION_TO_START_ROW,
                                                            IndexComponentType.PARTITION_KEY_BLOCKS,
                                                            IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS,
                                                            IndexComponentType.CLUSTERING_KEY_BLOCKS,
                                                            IndexComponentType.CLUSTERING_KEY_BLOCK_OFFSETS };

    private final IndexComponents.ForRead components;
    private final Map<IndexComponentType, Long> lengths;
    private final PageChecksums.Loaded checksums;

    private V10KeyChecksums(IndexComponents.ForRead components, Map<IndexComponentType, Long> lengths, PageChecksums.Loaded checksums)
    {
        this.components = components;
        this.lengths = lengths;
        this.checksums = checksums;
    }

    static boolean isKeyFile(IndexComponentType type)
    {
        return Arrays.asList(KEY_FILES).contains(type);
    }

    static V10KeyChecksums load(IndexComponents.ForRead components, MetadataSource source) throws IOException
    {
        Map<IndexComponentType, Long> lengths = readLengths(components, source);
        try (FileHandle file = openChecksums(components, lengths))
        {
            return new V10KeyChecksums(components, lengths, PageChecksums.Loaded.load(file, 0L, pagesBefore(null, lengths)));
        }
    }

    /**
     * @return the file with the checksums, which compares its pages with their own
     */
    static FileHandle openChecksums(IndexComponents.ForRead components, MetadataSource source) throws IOException
    {
        return openChecksums(components, readLengths(components, source));
    }

    private static FileHandle openChecksums(IndexComponents.ForRead components, Map<IndexComponentType, Long> lengths) throws IOException
    {
        IndexComponent.ForRead component = V10OnDiskFormat.requireComponent(components, IndexComponentType.GROUP_PAGE_CHECKSUMS);
        long length = PageChecksums.Writer.bytes(pagesBefore(null, lengths));
        return V10OnDiskFormat.createFileHandle(component, PageChecksums.selfCheck(component.file(), 0L, length, null), length);
    }

    private static Map<IndexComponentType, Long> readLengths(IndexComponents.ForRead components, MetadataSource source) throws IOException
    {
        String metaPath = components.get(IndexComponentType.GROUP_META).file().path();
        if (!source.has(META_NAME))
            throw new CorruptIndexException("Missing " + META_NAME + " metadata entry", metaPath);
        List<IndexComponentType> files = keyFiles(components);
        Map<IndexComponentType, Long> lengths = new EnumMap<>(IndexComponentType.class);
        try (IndexInput input = source.get(META_NAME))
        {
            if (input.length() != (long) files.size() * Long.BYTES)
                throw new CorruptIndexException("Invalid " + META_NAME + " metadata length " + input.length(), metaPath);
            for (IndexComponentType file : files)
                lengths.put(file, input.readLong());
        }
        return lengths;
    }

    private static List<IndexComponentType> keyFiles(IndexComponents components)
    {
        Set<IndexComponentType> ofFormat = components.expectedComponentsForVersion();
        List<IndexComponentType> files = new ArrayList<>(KEY_FILES.length);
        for (IndexComponentType file : KEY_FILES)
        {
            if (ofFormat.contains(file))
                files.add(file);
        }
        return files;
    }

    /**
     * @return the number of pages of the files before one of them, or of all if it is {@code null}
     */
    private static long pagesBefore(IndexComponentType end, Map<IndexComponentType, Long> lengths)
    {
        long pages = 0;
        for (IndexComponentType file : KEY_FILES)
        {
            if (file == end)
                break;
            pages += PageChecksums.pageCount(lengths.getOrDefault(file, 0L));
        }
        return pages;
    }

    FileHandle open(IndexComponentType file) throws IOException
    {
        IndexComponent.ForRead component = V10OnDiskFormat.requireComponent(components, file);
        long length = lengths.get(file);
        return V10OnDiskFormat.createFileHandle(component,
                                                new PageChecksums(component.file(), checksums, pagesBefore(file, lengths), length, null),
                                                length);
    }

    /**
     * Has the outputs of the key files while they are written.
     */
    static final class Writer
    {
        private final IndexComponents.ForWrite components;
        private final Map<IndexComponentType, PageChecksumsOutput> outputs = new EnumMap<>(IndexComponentType.class);

        Writer(IndexComponents.ForWrite components)
        {
            this.components = components;
        }

        PageChecksumsOutput open(IndexComponentType file) throws IOException
        {
            PageChecksumsOutput output = new PageChecksumsOutput(components.addOrGet(file).openOutput(),
                                                                 () -> components.tmpFileFor(file.representation + "_page_checksums"));
            outputs.put(file, output);
            return output;
        }

        /**
         * To be called when all outputs are closed.
         */
        void finish(MetadataWriter metadataWriter) throws IOException
        {
            List<IndexComponentType> files = keyFiles(components);
            try (SequentialWriter file = components.addOrGet(IndexComponentType.GROUP_PAGE_CHECKSUMS).openUnchecksummedOutput();
                 IndexOutput lengths = metadataWriter.builder(META_NAME))
            {
                PageChecksums.Writer writer = new PageChecksums.Writer(file);
                for (IndexComponentType type : files)
                {
                    PageChecksumsOutput output = outputs.get(type);
                    output.copyChecksumsTo(writer);
                    lengths.writeLong(output.getFilePointer());
                }
                writer.finish();
            }
            discard();
        }

        void discard()
        {
            for (PageChecksumsOutput output : outputs.values())
                output.discardChecksums();
            outputs.clear();
        }
    }
}
