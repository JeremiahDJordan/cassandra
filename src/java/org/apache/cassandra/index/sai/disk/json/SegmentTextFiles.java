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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.FileAhead;
import org.apache.cassandra.index.json.text.TextFiles;
import org.apache.cassandra.index.json.text.TextInput;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

/**
 * The files of the words of the analyzed paths, beside the others of a segment and with names like theirs. One that is opened stays the same until the end, even if another
 * one has its name by then.
 */
final class SegmentTextFiles implements TextFiles, Closeable
{
    /** Of a part that is read whole. */
    private static final int MAX_BYTES_AT_ONCE = 1 << 19;

    private final SegmentFiles files;
    /** Of the segment that is read, with the file that has it and the small parts, {@code null} for one that is written. */
    @Nullable
    private final SegmentHead head;
    @Nullable
    private final FileHandle meta;
    @Nullable
    private final SegmentChecksums checksums;
    private final boolean isForMerge;
    /** By name. Guarded by itself. */
    private final Map<String, TextInput> opened = new HashMap<>();

    /**
     * @param meta stays that of the caller
     */
    SegmentTextFiles(SegmentFiles files, @Nullable SegmentHead head, @Nullable FileHandle meta, @Nullable SegmentChecksums checksums, boolean isForMerge)
    {
        this.files = files;
        this.head = head;
        this.meta = meta;
        this.checksums = checksums;
        this.isForMerge = isForMerge;
    }

    private File file(String name)
    {
        SegmentFiles.Component component = SegmentFiles.Component.ofText(name);
        return component != null ? files.file(component) : files.metaWriter().file(name);
    }

    @Override
    public IndexOutput create(String name) throws IOException
    {
        SegmentFiles.Component component = SegmentFiles.Component.ofText(name);
        return component != null ? files.create(component) : SegmentFiles.create(files.metaWriter().create(name));
    }

    @Override
    public TextInput open(String name) throws IOException
    {
        SegmentFiles.Component component = SegmentFiles.Component.ofText(name);
        synchronized (opened)
        {
            // the file stays open when a clone or a slice is closed
            if (head == null || component != null)
                return file(name, component).clone();
            SegmentHead.Entry part = head.entry(name);
            if (part == null)
                throw new NoSuchFileException(name);
            return file(SegmentFiles.Component.META.name, SegmentFiles.Component.META).slice(name, part.place, part.length);
        }
    }

    /**
     * Asks for what is needed to open the words: their parts of the last file, and the first and the last page of each other one.
     *
     * @param prefetches for files that aren't mapped, which are read as they are needed without it
     */
    void askForStart(@Nullable Prefetches prefetches) throws IOException
    {
        SegmentHead.Entry metaEntry = head.entry(META);
        SegmentHead.Entry treeEntry = head.entry(TREE);
        if (metaEntry == null || treeEntry == null)
            return;
        askFor(prefetches, meta, metaEntry.place, metaEntry.place + metaEntry.length);
        if (treeEntry.length > 0 && treeEntry.length <= MAX_BYTES_AT_ONCE)
            askFor(prefetches, meta, treeEntry.place, treeEntry.place + treeEntry.length);
        for (SegmentFiles.Component component : files.components())
        {
            if (!component.isOfText)
                continue;
            FileHandle file = openFile(component.name, component);
            synchronized (opened)
            {
                opened.put(component.name, isForMerge ? TextInput.openForMerge(component.name, file) : TextInput.open(component.name, file));
            }
            if (file.dataLength() > 0)
            {
                askFor(prefetches, file, 0, 1);
                askFor(prefetches, file, file.dataLength() - 1, file.dataLength());
            }
        }
    }

    private static void askFor(@Nullable Prefetches prefetches, FileHandle file, long from, long to)
    {
        // the one does nothing for files through the chunk cache, the other nothing for mapped ones
        file.rebuffererFactory().willNeed(from, to);
        if (prefetches != null)
            prefetches.ask(file, from, to);
    }

    private TextInput file(String name, @Nullable SegmentFiles.Component component) throws IOException
    {
        TextInput input = opened.get(name);
        if (input == null)
        {
            FileHandle handle = openFile(name, component);
            input = isForMerge && component != null && component.isOfText ? TextInput.openForMerge(name, handle) : TextInput.open(name, handle);
            opened.put(name, input);
        }
        return input;
    }

    private FileHandle openFile(String name, @Nullable SegmentFiles.Component component) throws IOException
    {
        if (component == SegmentFiles.Component.META)
            return meta.sharedCopy();
        if (head != null)
            return isForMerge ? files.openForMerge(component, head, checksums) : files.open(component, head, checksums);
        try
        {
            return component != null ? files.builder(component).complete() : new FileHandle.Builder(file(name)).complete();
        }
        catch (UncheckedIOException e)
        {
            throw e.getCause();
        }
    }

    @Override
    public IndexInput openWhole(String name) throws IOException
    {
        if (head == null || checksums == null)
            return open(name).whole();
        SegmentFiles.Component component = SegmentFiles.Component.ofText(name);
        if (component != null)
        {
            // the caller closes what it gets, but not the file
            if (isForMerge)
                return open(name).clone();
            FileHandle handle;
            synchronized (opened)
            {
                handle = file(name, component).handle();
            }
            return TextInput.openForMerge(name, SegmentFiles.copyForMerge(handle, checksums.of(component)));
        }
        SegmentHead.Entry part = head.entry(name);
        if (part == null)
            throw new NoSuchFileException(name);
        FileHandle metaHandle = SegmentFiles.copyForMerge(meta, checksums.of(SegmentFiles.Component.META));
        return TextInput.openForMerge(name, metaHandle, part.place, part.length);
    }

    @Override
    public Ahead openAhead(String name) throws IOException
    {
        SegmentFiles.Component component = SegmentFiles.Component.ofText(name);
        SegmentHead.Entry part = component == null ? head.entry(name) : null;
        SegmentFiles.Component file = component == null ? SegmentFiles.Component.META : component;
        FileHandle handle;
        synchronized (opened)
        {
            handle = file(file.name, file).handle();
        }
        return new FileAhead(handle, part == null ? 0 : part.place, part == null ? handle.dataLength() : part.length);
    }

    @Override
    public boolean areCompared()
    {
        return checksums != null;
    }

    @Override
    public void sync(String name)
    {
        // IndexOutputWriter syncs on close, and small parts are copied into Meta
    }

    @Override
    public void close()
    {
        synchronized (opened)
        {
            FileUtils.closeQuietly(opened.values());
        }
    }
}
