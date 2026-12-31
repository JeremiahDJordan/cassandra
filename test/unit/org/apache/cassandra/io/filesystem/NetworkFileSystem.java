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

package org.apache.cassandra.io.filesystem;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessMode;
import java.nio.file.CopyOption;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.spi.FileSystemProvider;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.util.RandomAccessReader;

/**
 * A file system with the sstables on a storage that isn't a local disk. Their files can't be mapped, and those of indexes can't be changed after they were written. If it is
 * told so, a read takes as long as the fastest {@link Layer} that has its page. A page that isn't in the faster ones is fetched whole, once for all that wait for it, and is in
 * them from then on.
 * Files of indexes can only be opened by a handle of the storage provider, see {@link OpenByPath}.
 * Files are told apart by their names, so commit logs, hints and transaction logs are as on the file system below.
 */
public class NetworkFileSystem extends ForwardingFileSystem
{
    /**
     * What a read can come from. Each has a time of its own, and the last one has all pages.
     */
    public enum Layer
    {
        FAST,
        MIDDLE,
        SLOW
    }

    /**
     * What happens when a file of an index that is on the storage is opened by its path, and not by {@link #ofHandle}. The markers of complete builds can be.
     */
    public enum OpenByPath
    {
        REFUSED,
        /** Each is logged with its stack trace. */
        LOGGED,
        ALLOWED
    }

    private static final Logger logger = LoggerFactory.getLogger(NetworkFileSystem.class);

    /** From the middle and the slow layer at the same time. */
    private static final int MAX_READS = 32;

    private static final Pattern SSTABLE = Pattern.compile("[a-z]{2}-[^-]+-[a-z]+-(.+)");
    private static final String SAI = "SAI";

    public final StorageReads reads = new StorageReads();
    private final Semaphore readsAtOnce = new Semaphore(MAX_READS);
    private final AtomicLong slowReads = new AtomicLong();
    /** By file and number. */
    private final Map<Path, Map<Long, Page>> pages = new ConcurrentHashMap<>();
    private final FileSystemProvider provider;
    private final AtomicReference<String> damage = new AtomicReference<>();
    private volatile BiPredicate<String, Integer> failRead;

    /** By layer how long a read takes, or -1 if the layer isn't there. */
    private final AtomicLongArray nanos = new AtomicLongArray(new long[]{ -1, -1, 0 });
    private volatile long requestNanos;
    private volatile long longNanos;
    private volatile int readsForOneLong;
    private volatile int pageBytes = 1 << 16;
    private volatile int chunkBytes = RandomAccessReader.DEFAULT_BUFFER_SIZE;
    private volatile boolean refusesRename;
    private volatile Predicate<Path> isFinished = file -> true;
    private volatile OpenByPath openByPath = OpenByPath.REFUSED;

    /** Guarded by itself. */
    private static final class Page
    {
        /** The fastest one that has it. */
        Layer layer = Layer.SLOW;
        /** Of a thread that brings it to the fastest layer just now. */
        @Nullable
        CompletableFuture<Void> fetch;
    }

    public NetworkFileSystem(FileSystem delegate)
    {
        super(delegate);
        provider = new Provider(delegate.provider());
    }

    /**
     * @param time of a read from the layer, or a negative one to leave the layer out, which {@link Layer#SLOW} can't be
     */
    public void setReadTime(Layer layer, long time, TimeUnit unit)
    {
        assert time >= 0 || layer != Layer.SLOW;
        nanos.set(layer.ordinal(), time < 0 ? -1 : unit.toNanos(time));
        pages.clear();
    }

    /**
     * @param failRead tells by the kind of file and the number of bytes which reads fail, {@code null} for none
     */
    public void failReadsWhen(@Nullable BiPredicate<String, Integer> failRead)
    {
        this.failRead = failRead;
    }

    /** Changes a byte in one transfer of this kind of file, leaving the file itself alone. */
    public void damageNextReadOf(@Nullable String kind)
    {
        damage.set(kind);
    }

    /**
     * Makes some reads from {@link Layer#SLOW} take longer.
     *
     * @param reads how many there are for one of them, 0 for none
     */
    public void setLongReads(long time, TimeUnit unit, int reads)
    {
        longNanos = unit.toNanos(time);
        readsForOneLong = reads;
    }

    /**
     * @param time of asking whether a file exists, or for its length
     */
    public void setRequestTime(long time, TimeUnit unit)
    {
        requestNanos = unit.toNanos(time);
    }

    /**
     * @param bytes of the pages that the layers have, which is a power of 2
     */
    public void setPageBytes(int bytes)
    {
        pageBytes = bytes;
        pages.clear();
    }

    /**
     * @param bytes of the chunks in which searches read files, which is a power of 2
     */
    public void setChunkBytes(int bytes)
    {
        chunkBytes = bytes;
    }

    public int chunkBytes()
    {
        return chunkBytes;
    }

    /**
     * @param isFinished tells which files are on the storage, by the paths below this file system. The others are local, and can be opened for writing again.
     */
    public void setFinished(Predicate<Path> isFinished)
    {
        this.isFinished = isFinished;
    }

    /**
     * @param refusesRename whether the files of indexes can't be renamed
     */
    public void setRefusesRename(boolean refusesRename)
    {
        this.refusesRename = refusesRename;
    }

    /**
     * Forgets the pages of all layers but the slow one.
     */
    public void emptyFasterLayers()
    {
        pages.clear();
    }

    /**
     * Forgets the pages of {@link Layer#FAST} only.
     */
    public void emptyFastLayer()
    {
        for (Map<Long, Page> ofFile : pages.values())
        {
            for (Page page : ofFile.values())
            {
                synchronized (page)
                {
                    if (page.layer == Layer.FAST)
                        page.layer = has(Layer.MIDDLE) ? Layer.MIDDLE : Layer.SLOW;
                }
            }
        }
    }

    private boolean has(Layer layer)
    {
        return nanos.get(layer.ordinal()) >= 0;
    }

    /**
     * @return the same file as on a local disk, as one is that was just written: it can be mapped, and reads take no time and aren't counted
     */
    public Path local(Path path)
    {
        return unwrap(path);
    }

    /**
     * @return the same file as on the storage, whatever file system the path is of
     */
    public Path remote(Path path)
    {
        return wrap(path);
    }

    public void setOpenByPath(OpenByPath openByPath)
    {
        this.openByPath = openByPath;
    }

    /**
     * @return the same file for one handle, which can open it once
     */
    public Path ofHandle(Path path)
    {
        return new HandlePath(unwrap(path));
    }

    private void checkOpen(Path path, Path file, String kind)
    {
        boolean isOfHandle = path instanceof HandlePath && !((HandlePath) path).isOpened.getAndSet(true);
        if (isOfHandle || openByPath == OpenByPath.ALLOWED || !isOfIndex(kind) || isMarker(kind) || !isFinished.test(file))
            return;
        if (openByPath == OpenByPath.REFUSED)
            refuse("open by its path, only by a handle of its provider,", file);
        logger.warn("Opened by its path: {}", kind, new Exception());
    }

    /**
     * @return {@code null} for other files than those of sstables, and otherwise the name of the component, for those of SAI only the last part of it after {@code SAI}
     */
    @Nullable
    public static String kindOf(String fileName)
    {
        Matcher matcher = SSTABLE.matcher(fileName);
        if (!matcher.matches())
            return null;
        String component = matcher.group(1);
        if (!component.startsWith(SAI))
            return component;
        return SAI + ' ' + component.substring(1 + Math.max(component.lastIndexOf('+'), component.lastIndexOf('_')));
    }

    static boolean isOfIndex(@Nullable String kind)
    {
        return kind != null && kind.startsWith("SAI ");
    }

    /**
     * SAI reads what tells that a build of an index is complete by the path of the file.
     */
    private static boolean isMarker(String kind)
    {
        return kind.endsWith("ColumnComplete.db") || kind.endsWith("GroupComplete.db");
    }

    @Nullable
    private static String kindOf(Path path)
    {
        Path name = path.getFileName();
        return name == null ? null : kindOf(name.toString());
    }

    private void refuse(String what, Path path)
    {
        throw new UnsupportedOperationException("The storage can't " + what + ' ' + path);
    }

    /**
     * All pages of a read are fetched at the same time, as one request to the slowest layer that is needed for them.
     */
    private void waitForRead(Path path, String kind, long position, long bytes)
    {
        long start = System.nanoTime();
        Layer fastest = has(Layer.FAST) ? Layer.FAST : has(Layer.MIDDLE) ? Layer.MIDDLE : Layer.SLOW;
        Layer slowest = fastest;
        long first = position / pageBytes;
        long last = (position + bytes - 1) / pageBytes;
        Map<Long, Page> ofFile = pages.computeIfAbsent(path, p -> new ConcurrentHashMap<>());
        List<Page> fetched = new ArrayList<>();
        List<CompletableFuture<Void>> fetchedByOthers = new ArrayList<>();
        for (long number = first; number <= last; number++)
        {
            Page page = ofFile.computeIfAbsent(number, n -> new Page());
            synchronized (page)
            {
                if (page.layer.compareTo(slowest) > 0)
                    slowest = page.layer;
                if (page.layer == fastest)
                    continue;
                if (page.fetch == null)
                {
                    page.fetch = new CompletableFuture<>();
                    fetched.add(page);
                }
                else
                {
                    fetchedByOthers.add(page.fetch);
                }
            }
        }
        if (!fetched.isEmpty() || fetchedByOthers.isEmpty())
            waitForLayer(slowest);
        for (Page page : fetched)
        {
            synchronized (page)
            {
                page.layer = fastest;
                page.fetch.complete(null);
                page.fetch = null;
            }
        }
        for (CompletableFuture<Void> fetch : fetchedByOthers)
            fetch.join();
        reads.add(new StorageReads.Read(kind, Thread.currentThread().getName(), start, System.nanoTime(), bytes, slowest), path + ":", first, last);
    }

    private void waitForLayer(Layer layer)
    {
        long time = nanos.get(layer.ordinal());
        if (layer == Layer.SLOW && readsForOneLong > 0 && slowReads.incrementAndGet() % readsForOneLong == 0)
            time = longNanos;
        if (time == 0)
            return;
        if (layer == Layer.FAST)
        {
            waitFor(time);
            return;
        }
        readsAtOnce.acquireUninterruptibly();
        try
        {
            waitFor(time);
        }
        finally
        {
            readsAtOnce.release();
        }
    }

    private void waitForRequest(StorageReads.Request request)
    {
        waitFor(requestNanos);
        reads.add(request);
    }

    private static void waitFor(long nanos)
    {
        long end = System.nanoTime() + nanos;
        for (long left = nanos; left > 0; left = end - System.nanoTime())
        {
            LockSupport.parkNanos(left);
            // else it would return at once
            if (Thread.currentThread().isInterrupted())
                return;
        }
    }

    @Override
    protected Path wrap(Path p)
    {
        return p == null || p instanceof NetworkPath ? p : new NetworkPath(p);
    }

    @Override
    protected Path unwrap(Path p)
    {
        return p instanceof NetworkPath ? ((NetworkPath) p).delegate() : p;
    }

    @Override
    public FileSystemProvider provider()
    {
        return provider;
    }

    private class NetworkPath extends ForwardingPath
    {
        NetworkPath(Path delegate)
        {
            super(delegate);
        }

        @Override
        protected Path wrap(Path p)
        {
            return NetworkFileSystem.this.wrap(p);
        }

        @Override
        protected Path unwrap(Path p)
        {
            return NetworkFileSystem.this.unwrap(p);
        }

        @Override
        public FileSystem getFileSystem()
        {
            return NetworkFileSystem.this;
        }
    }

    private final class HandlePath extends NetworkPath
    {
        private final AtomicBoolean isOpened = new AtomicBoolean();

        private HandlePath(Path delegate)
        {
            super(delegate);
        }
    }

    private class Provider extends ForwardingFileSystemProvider
    {
        Provider(FileSystemProvider delegate)
        {
            super(delegate);
        }

        @Override
        protected Path wrap(Path p)
        {
            return NetworkFileSystem.this.wrap(p);
        }

        @Override
        protected Path unwrap(Path p)
        {
            return NetworkFileSystem.this.unwrap(p);
        }

        @Override
        public FileChannel newFileChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException
        {
            Path file = unwrap(path);
            String kind = kindOf(file);
            if (kind == null)
                return delegate().newFileChannel(file, options, attrs);
            boolean isWritten = options.contains(StandardOpenOption.WRITE) || options.contains(StandardOpenOption.APPEND);
            if (isWritten && Files.exists(file))
            {
                if (isOfIndex(kind) && isFinished.test(file))
                    refuse("open an existing file for writing:", file);
                pages.remove(file);
            }
            if (!isWritten)
                checkOpen(path, file, kind);
            return new Channel(delegate().newFileChannel(file, options, attrs), file, kind);
        }

        @Override
        public SeekableByteChannel newByteChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException
        {
            return newFileChannel(path, options, attrs);
        }

        @Override
        public InputStream newInputStream(Path path, OpenOption... options) throws IOException
        {
            if (kindOf(path) == null)
                return super.newInputStream(path, options);
            return Channels.newInputStream(newFileChannel(path, new HashSet<>(Arrays.asList(options))));
        }

        @Override
        public OutputStream newOutputStream(Path path, OpenOption... options) throws IOException
        {
            if (kindOf(path) == null)
                return super.newOutputStream(path, options);
            Set<OpenOption> all = new HashSet<>(Arrays.asList(options));
            if (all.isEmpty())
            {
                all.add(StandardOpenOption.CREATE);
                all.add(StandardOpenOption.TRUNCATE_EXISTING);
            }
            all.add(StandardOpenOption.WRITE);
            return Channels.newOutputStream(newFileChannel(path, all));
        }

        @Override
        public AsynchronousFileChannel newAsynchronousFileChannel(Path path, Set<? extends OpenOption> options, ExecutorService executor, FileAttribute<?>... attrs) throws IOException
        {
            if (kindOf(path) != null)
                refuse("open for asynchronous reads:", path);
            return super.newAsynchronousFileChannel(path, options, executor, attrs);
        }

        @Override
        public void move(Path source, Path target, CopyOption... options) throws IOException
        {
            if (refusesRename && (isOfIndex(kindOf(source)) || isOfIndex(kindOf(target))))
                refuse("rename to " + target.getFileName() + ':', source);
            super.move(source, target, options);
            Map<Long, Page> ofFile = pages.remove(unwrap(source));
            if (ofFile == null)
                pages.remove(unwrap(target));
            else
                pages.put(unwrap(target), ofFile);
        }

        @Override
        public void checkAccess(Path path, AccessMode... modes) throws IOException
        {
            if (path instanceof NetworkPath && kindOf(path) != null)
                waitForRequest(StorageReads.Request.EXISTS);
            super.checkAccess(path, modes);
        }

        @Override
        public <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options) throws IOException
        {
            if (path instanceof NetworkPath && kindOf(path) != null)
                waitForRequest(StorageReads.Request.LENGTH);
            return super.readAttributes(path, type, options);
        }

        @Override
        public void delete(Path path) throws IOException
        {
            super.delete(path);
            pages.remove(unwrap(path));
        }

        @Override
        public boolean deleteIfExists(Path path) throws IOException
        {
            pages.remove(unwrap(path));
            return super.deleteIfExists(path);
        }
    }

    private class Channel extends ForwardingFileChannel
    {
        private final Path path;
        private final String kind;

        Channel(FileChannel delegate, Path path, String kind)
        {
            super(delegate);
            this.path = path;
            this.kind = kind;
        }

        private void beforeRead(long position, long bytes) throws IOException
        {
            long available = Math.min(bytes, super.size() - position);
            if (available > 0)
                waitForRead(path, kind, position, available);
        }

        @Override
        public long size() throws IOException
        {
            waitForRequest(StorageReads.Request.LENGTH);
            return super.size();
        }

        @Override
        public int read(ByteBuffer dst) throws IOException
        {
            beforeRead(position(), dst.remaining());
            return super.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException
        {
            long bytes = 0;
            for (int i = offset; i < offset + length; i++)
                bytes += dsts[i].remaining();
            beforeRead(position(), bytes);
            return super.read(dsts, offset, length);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException
        {
            BiPredicate<String, Integer> fail = failRead;
            if (fail != null && fail.test(kind, dst.remaining()))
                throw new IOException("Storage read failed");
            beforeRead(position, dst.remaining());
            int bytes = super.read(dst, position);
            String target = damage.get();
            if (bytes > 0 && kind.equals(target) && damage.compareAndSet(target, null))
                dst.put(dst.position() - bytes, (byte) ~dst.get(dst.position() - bytes));
            return bytes;
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException
        {
            beforeRead(position, count);
            return super.transferTo(position, count, target);
        }

        @Override
        public FileChannel truncate(long size) throws IOException
        {
            if (isOfIndex(kind) && size < super.size())
                refuse("cut", path);
            super.truncate(size);
            return this;
        }

        @Override
        public FileChannel position(long newPosition) throws IOException
        {
            super.position(newPosition);
            return this;
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size)
        {
            refuse("map", path);
            return null;
        }
    }
}
