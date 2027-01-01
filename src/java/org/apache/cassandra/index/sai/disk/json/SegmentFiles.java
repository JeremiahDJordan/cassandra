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
import java.io.UncheckedIOException;
import java.nio.ByteOrder;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.index.json.text.CorruptTextException;
import org.apache.cassandra.index.json.text.TextFiles;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextSegment;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.utils.SyncUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_MAPPED;

/**
 * The files of a segment. Their number doesn't depend on the paths.
 */
public final class SegmentFiles
{
    enum Component
    {
        /** Blocks of keys with their rows, or where these are. */
        KEYS("Keys", IndexComponentType.JSON_KEYS),
        /** The longer lists of rows. */
        ROWS("Rows", IndexComponentType.JSON_ROWS),
        /** For each path in most rows the rank of the value of each row, and for others where their values are. */
        RANKS("Ranks", IndexComponentType.JSON_RANKS),
        /** The key of each row, which isn't part of the segment itself. */
        ROW_KEYS("RowKeys", IndexComponentType.JSON_ROW_KEYS),
        /** Of the words of the analyzed paths: their rows. */
        TEXT_ROWS(TextFiles.ROWS, IndexComponentType.JSON_TEXT_ROWS, true),
        /** The positions of the words in the texts, if an analyzed path keeps them. */
        TEXT_POSITIONS(TextFiles.POSITIONS, IndexComponentType.JSON_TEXT_POSITIONS, true),
        /** The words. */
        TEXT_WORDS(TextFiles.WORDS, IndexComponentType.JSON_TEXT_WORDS, true),
        /** How long the texts are. */
        TEXT_LENGTHS(TextFiles.LENGTHS, IndexComponentType.JSON_TEXT_LENGTHS, true),
        /** The most frequent words for the first characters of words. */
        TEXT_STARTS(TextFiles.STARTS, IndexComponentType.JSON_TEXT_STARTS, true),
        /** A bit for each row for very frequent words. */
        TEXT_BITS(TextFiles.BITS, IndexComponentType.JSON_TEXT_BITS, true),
        /** The {@link SegmentHead head} and the small parts that each search needs. It is written last. */
        META("Meta", IndexComponentType.JSON_META);

        final String name;
        private final IndexComponentType type;
        /** Whether only segments with analyzed paths have it. */
        final boolean isOfText;
        private final String fileName;

        Component(String name, IndexComponentType type)
        {
            this.name = name;
            this.type = type;
            this.isOfText = false;
            this.fileName = name + ".db";
        }

        Component(String fileName, IndexComponentType type, boolean isOfText)
        {
            this.name = fileName;
            this.type = type;
            this.isOfText = isOfText;
            this.fileName = fileName;
        }

        /**
         * @return the one that has this name in the {@link SegmentHead head}, {@code null} if the name is unknown
         */
        @Nullable
        static Component of(String name)
        {
            for (Component component : values())
            {
                if (component.name.equals(name))
                    return component;
            }
            return null;
        }

        /**
         * @param name one of {@link TextFiles#names}
         * @return {@code null} for a part of {@link #META}
         */
        @Nullable
        static Component ofText(String name)
        {
            for (Component component : values())
            {
                if (component.isOfText && component.fileName.equals(name))
                    return component;
            }
            return null;
        }
    }

    /** The format of the SAI headers. */
    static final Version VERSION = Version.GA;

    /** Those of a part of a build, or of a test, by their names. */
    @Nullable
    private final Function<String, File> naming;
    /** Those of an sstable. */
    @Nullable
    private final IndexComponents.ForWrite components;
    /** What the documents are of, as the names of the files don't say it. */
    final String column;
    /** The paths whose strings have {@link SegmentKeys#GRAM} keys. */
    private final Set<String> patternPaths;
    /** The analyzed paths, whose words are in files of their own, or {@code null} if there are none. */
    @Nullable
    final TextPaths textPaths;
    /** Whether searches open them, and not a build that isn't over or whose sstable isn't in the table yet. */
    final boolean isForSearches;
    private final List<File> temporary = new ArrayList<>();
    /** What the writers of a build have made of the last file so far. */
    private final MetaWriter metaWriter = new MetaWriter(this);

    @VisibleForTesting
    public SegmentFiles(File directory)
    {
        this(name -> new File(directory, name), "", Collections.emptySet());
    }

    @VisibleForTesting
    SegmentFiles(Function<String, File> naming, String column, Set<String> patternPaths)
    {
        this(naming, column, patternPaths, null);
    }

    @VisibleForTesting
    SegmentFiles(Function<String, File> naming, String column, Set<String> patternPaths, @Nullable TextPaths textPaths)
    {
        this(naming, null, column, patternPaths, textPaths, false);
    }

    /**
     * @param components of the index on an sstable, which exist or are written
     * @param column whose documents are in the segment; one of another column can't be opened
     * @param patternPaths those that have the keys for patterns; a segment with other ones can't be opened
     * @param textPaths the analyzed paths, {@code null} if there are none
     */
    public SegmentFiles(IndexComponents.ForWrite components, String column, Set<String> patternPaths, @Nullable TextPaths textPaths)
    {
        this(null, components, column, patternPaths, textPaths, false);
        for (Component component : components())
        {
            if (!components.has(component.type))
                components.addOrGet(component.type);
        }
    }

    private SegmentFiles(@Nullable Function<String, File> naming, @Nullable IndexComponents.ForWrite components, String column, Set<String> patternPaths,
                         @Nullable TextPaths textPaths, boolean isForSearches)
    {
        this.naming = naming;
        this.components = components;
        this.column = column;
        this.patternPaths = patternPaths;
        this.textPaths = textPaths;
        this.isForSearches = isForSearches;
    }

    /**
     * @return the same files, to be opened for searches
     */
    public SegmentFiles forSearches()
    {
        return new SegmentFiles(naming, components, column, patternPaths, textPaths, true);
    }

    /**
     * @return temporary files for a part of the segment's build
     */
    public SegmentFiles ofPart(int part)
    {
        return new SegmentFiles(name -> temporaryFile("part" + part + '_' + name), null, column, patternPaths, textPaths, false);
    }

    public Set<String> patternPaths()
    {
        return patternPaths;
    }

    /**
     * @param textPaths the analyzed paths, {@code null} if there are none
     * @return the types of all files of an sstable
     */
    public static Set<IndexComponentType> types(@Nullable TextPaths textPaths)
    {
        Set<IndexComponentType> types = EnumSet.noneOf(IndexComponentType.class);
        for (Component component : components(textPaths))
            types.add(component.type);
        return types;
    }

    private static List<Component> components(@Nullable TextPaths textPaths)
    {
        List<Component> components = new ArrayList<>();
        for (Component component : Component.values())
        {
            if (!component.isOfText || textPaths != null && (component != Component.TEXT_POSITIONS || textPaths.havePositions()))
                components.add(component);
        }
        return components;
    }

    List<Component> components()
    {
        return components(textPaths);
    }

    File file(Component component)
    {
        return components == null ? naming.apply(component.fileName) : components.get(component.type).file();
    }

    private File temporaryFile(String name)
    {
        try
        {
            return components == null ? naming.apply(name + Descriptor.TMP_EXT) : components.tmpFileFor(name);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @return a file on the local disk that isn't a part of the segment. It goes with the others when they are deleted, and at a start if it was left
     */
    File temporary(String name)
    {
        File file = temporaryFile(name);
        synchronized (temporary)
        {
            temporary.add(file);
        }
        return file;
    }

    /**
     * @return for opening the file as whoever has these files needs it, searches or a build
     */
    FileHandle.Builder builder(Component component)
    {
        // it knows files by their names, and somebody else who builds can give one again
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFile(file(component));
        return newBuilder(component);
    }

    private FileHandle.Builder newBuilder(Component component)
    {
        FileHandle.Builder builder;
        if (components == null)
        {
            builder = new FileHandle.Builder(file(component));
            if (isForSearches && JSON_INDEX_MAPPED.getBoolean())
                builder.mmapped(true).adviseRandom();
            else if (isForSearches)
                builder.withChunkCache(ChunkCache.instance);
        }
        else if (isForSearches)
            builder = StorageProvider.instance.fileHandleBuilderFor(components.get(component.type));
        else
            builder = StorageProvider.instance.indexBuildTimeFileHandleBuilderFor(components.get(component.type));
        return builder.order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * @throws CorruptSSTableException if the file isn't there, so that the segment can't be used and has to be built again. A file that can't be read is an
     * {@link FSReadError}, which says nothing of the segment
     */
    FileHandle open(Component component) throws IOException
    {
        return open(component, builder(component));
    }

    /**
     * Opens the last file, whose head has to be read past the handle before the checksums are known.
     */
    FileHandle openMeta(SegmentChecksums checksums)
    {
        return open(Component.META, builder(Component.META).comparePages(checksums.of(Component.META)));
    }

    private FileHandle open(Component component, FileHandle.Builder builder)
    {
        try
        {
            return builder.complete();
        }
        catch (UncheckedIOException | FSReadError e)
        {
            // a storage can open the file later, so that asking for the length fails
            if (e.getCause() instanceof NoSuchFileException)
                throw new CorruptSSTableException(e.getCause(), file(component));
            throw e;
        }
    }

    /**
     * Opens a file that the head names. Nothing is read of it. For a search its length is only asked for if the file is mapped, else the first search that reads the end finds
     * out that it is too short.
     *
     * @param checksums what each page is compared with
     * @throws CorruptSSTableException if the file isn't there, or is known to have another length
     */
    FileHandle open(Component component, SegmentHead head, SegmentChecksums checksums)
    {
        long length = length(component, head);
        FileHandle.Builder builder = builder(component);
        return open(component, length, builder.comparePages(checksums.of(component)));
    }

    /**
     * As {@link #open(Component, SegmentHead, SegmentChecksums)}, for reading the file from its start to its end.
     */
    FileHandle openForMerge(Component component, SegmentHead head, SegmentChecksums checksums)
    {
        long length = length(component, head);
        FileHandle.Builder builder = builder(component).bufferSize(V10RebuffererPageSource.SCAN_BUFFER_BYTES);
        return open(component, length, builder.comparePages(checksums.of(component)));
    }

    /**
     * @return whether the length of the file is compared before anything is read
     */
    private boolean needsLength(FileHandle.Builder builder)
    {
        return !isForSearches || builder.isMmapped();
    }

    private FileHandle open(Component component, long length, FileHandle.Builder builder)
    {
        if (!needsLength(builder))
            return open(component, builder.withLengthOverride(length));
        FileHandle file = open(component, builder);
        try
        {
            compareLength(component, length, file.dataLength());
            return file;
        }
        catch (Throwable t)
        {
            file.close();
            throw t;
        }
    }

    /**
     * Looks at the files with the words, which are opened by the first search that needs them.
     *
     * @throws CorruptSSTableException if one is known to be gone or to have another length
     */
    void checkText(SegmentHead head)
    {
        for (Component component : components())
        {
            if (!component.isOfText)
                continue;
            long length = length(component, head);
            if (needsLength(newBuilder(component)))
                compareLength(component, length, file(component).length());
        }
    }

    private long length(Component component, SegmentHead head)
    {
        SegmentHead.Entry entry = head.entry(component.name);
        if (entry == null || entry.isPart())
            throw new CorruptSSTableException(new IOException("The segment has no file " + component.name), file(Component.META));
        return entry.length;
    }

    void compareLength(Component component, long expected, long length)
    {
        if (length != expected)
            throw new CorruptSSTableException(new IOException("The file had " + expected + " bytes and has " + length), file(component));
    }

    /**
     * @return the same open file for reading it from its start to its end, even if another one has its name by now
     */
    static FileHandle copyForMerge(FileHandle file, PageCheck check)
    {
        return new FileHandle.Builder(file.file()).order(ByteOrder.LITTLE_ENDIAN).bufferSize(V10RebuffererPageSource.SCAN_BUFFER_BYTES).withLengthOverride(file.dataLength())
                                                  .comparePages(check).complete(f -> file.channel.sharedCopy());
    }

    /**
     * @return the analyzed paths, {@code null} if there are none
     */
    @Nullable
    public TextPaths textPaths()
    {
        return textPaths;
    }

    /**
     * @return for writing the words of the analyzed paths, before the last file of the segment is
     */
    SegmentTextFiles textFiles()
    {
        return new SegmentTextFiles(this, null, null, null, false);
    }

    /**
     * @return whether the segment was written to the end
     */
    public boolean isComplete()
    {
        return components == null ? file(Component.META).exists() : components.isComplete();
    }

    MetaWriter metaWriter()
    {
        return metaWriter;
    }

    /**
     * Makes the segment complete, when all of its files are on the disk.
     *
     * @throws CorruptSSTableException if the last file isn't as it was written
     */
    void finish() throws IOException
    {
        // each search needs its parts, and nothing reads all of it later
        try (FileHandle meta = open(Component.META))
        {
            FileChecksum.compare(meta);
        }
        if (components == null)
            return;
        SyncUtil.trySyncDir(components.descriptor().directory);
        components.markComplete();
        SyncUtil.trySyncDir(components.descriptor().directory);
    }

    /**
     * @return those of an sstable
     */
    public IndexComponents.ForWrite indexComponents()
    {
        return components;
    }

    /**
     * @param files closed by the caller
     * @param rowCount of the segment
     * @throws CorruptSSTableException if the words of the analyzed paths can't be used
     */
    TextSegment openText(TextFiles files, int rowCount) throws IOException
    {
        TextSegment text;
        try
        {
            text = TextSegment.open(files, textPaths);
        }
        catch (CorruptTextException | NoSuchFileException e)
        {
            throw new CorruptSSTableException(e, file(Component.META));
        }
        if (text.rows() == rowCount)
            return text;
        int rows = text.rows();
        text.close();
        throw new CorruptSSTableException(new IOException("The words are of " + rows + " rows, but the segment has " + rowCount), file(Component.META));
    }

    public void delete()
    {
        if (components == null)
        {
            for (Component component : components())
                file(component).deleteIfExists();
        }
        else
            components.forceDeleteAllComponents();
        synchronized (temporary)
        {
            for (File file : temporary)
                file.deleteIfExists();
        }
    }

    IndexOutput create(Component component) throws IOException
    {
        return metaWriter.create(component);
    }

    static IndexOutputWriter create(File file) throws IOException
    {
        return IndexFileUtils.instance().openOutput(file, ByteOrder.LITTLE_ENDIAN, false, VERSION);
    }

    public long bytes()
    {
        long bytes = 0;
        for (Component component : components())
            bytes += file(component).exists() ? file(component).length() : 0;
        return bytes;
    }

    public String toString()
    {
        StringBuilder text = new StringBuilder();
        for (Component component : components())
            text.append(component.name).append(' ').append(file(component).length()).append(' ');
        return text.toString();
    }
}
