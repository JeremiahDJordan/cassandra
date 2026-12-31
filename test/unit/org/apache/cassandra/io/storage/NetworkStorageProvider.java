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

package org.apache.cassandra.io.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.experimental.runners.Enclosed;
import org.junit.runners.model.RunnerBuilder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.NetworkFileSystem.Layer;
import org.apache.cassandra.io.filesystem.NetworkFileSystem.OpenByPath;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.MeasuredChunkCache;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_STORAGE_PROVIDER;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORE_MISSING_NATIVE_FILE_HINTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;

/**
 * Has the sstables on a {@link NetworkFileSystem} and reads them through the chunk cache. The files of indexes are local until their sstable is in its table, and
 * only the methods for builds can open them there. A new build of an SAI index has files of its own. It is used for all tests of a JVM that has
 * {@code cassandra.custom_storage_provider}, and these properties change it:
 * <ul>
 * <li>{@code cassandra.test.storage.fast_ms}, {@code .middle_ms} and {@code .slow_ms}: how long a read from each {@link Layer} takes. The two faster ones are left out
 * without it
 * <li>{@code .long_ms} and {@code .reads_for_one_long}: how long some reads from the slow layer take, and how many reads there are for one of them
 * <li>{@code .request_ms}: how long asking for a file or its length takes
 * <li>{@code .page_kb}: the size of the pages that the layers have
 * <li>{@code .chunk_kb}: the size of the chunks in which index files are read
 * <li>{@code .refuses_rename}: whether files of indexes can't be renamed
 * <li>{@code .open_by_path}: what happens when a file of an index is opened by its path, one of {@link OpenByPath}
 * </ul>
 */
public class NetworkStorageProvider extends StorageProvider.DefaultProvider
{
    /**
     * Runs the public nested classes of a test class with this provider. It is chosen when the first class of the server is loaded, so a class that extends one of the testers
     * can't set it itself.
     */
    public static class Runner extends Enclosed
    {
        public Runner(Class<?> outer, RunnerBuilder builder) throws Throwable
        {
            super(withProvider(outer), builder);
        }

        private static Class<?> withProvider(Class<?> outer)
        {
            CUSTOM_STORAGE_PROVIDER.setString(NetworkStorageProvider.class.getName());
            return outer;
        }
    }

    private static final String PREFIX = "cassandra.test.storage.";
    private static final Pattern LOG = Pattern.compile(".*_txn_.*\\.log");

    private final NetworkFileSystem fileSystem;

    public NetworkStorageProvider()
    {
        // the channels of the file system have no file descriptor
        IGNORE_MISSING_NATIVE_FILE_HINTS.setBoolean(true);
        // a build that writes the files of the one before again would be refused
        IMMUTABLE_SAI_COMPONENTS.setBoolean(true);
        fileSystem = new NetworkFileSystem(File.unsafeGetFilesystem());
        fileSystem.setReadTime(Layer.SLOW, property("slow_ms", 0), TimeUnit.MILLISECONDS);
        fileSystem.setReadTime(Layer.MIDDLE, property("middle_ms", -1), TimeUnit.MILLISECONDS);
        fileSystem.setReadTime(Layer.FAST, property("fast_ms", -1), TimeUnit.MILLISECONDS);
        fileSystem.setLongReads(property("long_ms", 0), TimeUnit.MILLISECONDS, property("reads_for_one_long", 0));
        fileSystem.setRequestTime(property("request_ms", 0), TimeUnit.MILLISECONDS);
        fileSystem.setPageBytes(property("page_kb", 64) << 10);
        fileSystem.setChunkBytes(property("chunk_kb", RandomAccessReader.DEFAULT_BUFFER_SIZE >> 10) << 10);
        fileSystem.setRefusesRename(Boolean.getBoolean(PREFIX + "refuses_rename")); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        fileSystem.setOpenByPath(OpenByPath.valueOf(System.getProperty(PREFIX + "open_by_path", OpenByPath.REFUSED.name()))); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        fileSystem.setFinished(file -> !isUnfinished(new File(file)));
        File.unsafeSetFilesystem(fileSystem);
        logger.info("The sstables are on a storage for tests");
    }

    private static int property(String name, int defaultValue)
    {
        return Integer.getInteger(PREFIX + name, defaultValue); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    /**
     * @return that of the provider in use, for changing it and for what was read
     */
    public static NetworkFileSystem fileSystem()
    {
        return ((NetworkStorageProvider) StorageProvider.instance).fileSystem;
    }

    /**
     * A descriptor makes the paths of its components from an URI, so they are of the default file system.
     */
    @Override
    public File withOpenOptions(File file, Component component)
    {
        return new File(fileSystem.remote(file.toPath()));
    }

    @Override
    public void invalidateFileSystemCache(File file)
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFile(file);
    }

    /**
     * Runs a search, or anything else, with nothing in the chunk cache. The layers below keep what they have.
     *
     * @return what was read meanwhile
     */
    public static StorageReads.Recording readsOf(Callable<?> search) throws Exception
    {
        ChunkCache.instance.clear();
        StorageReads reads = fileSystem().reads;
        reads.start();
        try
        {
            search.call();
        }
        catch (Throwable t)
        {
            reads.stop();
            throw t;
        }
        return reads.stop();
    }

    @Override
    public FileHandle.Builder fileHandleBuilderFor(Descriptor descriptor, Component component)
    {
        return new SSTableFileBuilder(descriptor.fileFor(component));
    }

    @Override
    public FileHandle.Builder fileHandleBuilderFor(IndexComponent.ForRead component)
    {
        return indexFileHandleBuilderFor(component.file());
    }

    @Override
    public FileHandle.Builder indexBuildTimeFileHandleBuilderFor(IndexComponent.ForRead component)
    {
        return new FileHandle.Builder(local(component.file())).mmapped(true);
    }

    public FileHandle.Builder indexFileHandleBuilderFor(File file)
    {
        // what this asks for isn't a request of the index
        if (isUnfinished(local(file)))
            throw new UnsupportedOperationException("The file is still local, so searches can't open it: " + file);
        return new FileHandle.Builder(new File(fileSystem.ofHandle(file.toPath()))).withChunkCache(MeasuredChunkCache.of(fileSystem.reads)).bufferSize(fileSystem.chunkBytes());
    }

    public FileHandle.Builder indexBuildTimeFileHandleBuilderFor(File file)
    {
        return new FileHandle.Builder(local(file));
    }

    @Override
    public FileChannel writeTimeReadFileChannelFor(File file) throws IOException
    {
        return super.writeTimeReadFileChannelFor(local(file));
    }

    private File local(File file)
    {
        return new File(fileSystem.local(file.toPath()));
    }

    /**
     * The files of an sstable are on the storage when the transaction that writes it has committed, and until then its log says that it is new. Those of a later build of an index are
     * complete when its marker is there.
     */
    private static boolean isUnfinished(File file)
    {
        Optional<Version.ParsedFileName> component = Version.tryParseFileName(file.name());
        if (component.isPresent())
        {
            IndexComponentType marker = component.get().indexName == null ? IndexComponentType.GROUP_COMPLETION_MARKER : IndexComponentType.COLUMN_COMPLETION_MARKER;
            String build = file.name().substring(0, file.name().lastIndexOf('+') + 1);
            if (!new File(file.parent(), build + marker.representation + ".db").exists())
                return true;
        }
        String sstable = '/' + file.name().substring(0, file.name().lastIndexOf('-') + 1);
        for (File log : file.parent().tryList(other -> LOG.matcher(other.name()).matches()))
        {
            List<String> records;
            try
            {
                records = Files.readAllLines(log.toPath());
            }
            catch (IOException e)
            {
                // deleted at the end of the transaction
                continue;
            }
            boolean isNew = false;
            boolean isCommitted = false;
            for (String record : records)
            {
                isNew |= record.startsWith("ADD:") && record.contains(sstable);
                isCommitted |= record.startsWith("COMMIT:");
            }
            if (isNew && !isCommitted)
                return true;
        }
        return false;
    }

    /**
     * The sstables' own files are mapped if {@code disk_access_mode} says so, which the storage refuses.
     */
    private class SSTableFileBuilder extends FileHandle.Builder
    {
        SSTableFileBuilder(File file)
        {
            super(file);
        }

        @Override
        public FileHandle.Builder withChunkCache(ChunkCache chunkCache)
        {
            return super.withChunkCache(chunkCache == null ? null : MeasuredChunkCache.of(fileSystem.reads));
        }

        @Override
        public FileHandle.Builder mmapped(boolean mmapped)
        {
            return this;
        }

        @Override
        public FileHandle.Builder mmapped(Config.DiskAccessMode diskAccessMode)
        {
            return this;
        }
    }
}
