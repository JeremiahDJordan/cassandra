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
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
 * A file system with the sstables on a storage that isn't a local disk. Their files can't be mapped, and those of indexes can't be changed after they were written.
 * Files of indexes can only be opened by a handle of the storage provider, see {@link OpenByPath}.
 * Files are told apart by their names, so commit logs, hints and transaction logs are as on the file system below.
 */
public class NetworkFileSystem extends ForwardingFileSystem
{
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

    private static final Pattern SSTABLE = Pattern.compile("[a-z]{2}-[^-]+-[a-z]+-(.+)");
    private static final String SAI = "SAI";

    public final StorageReads reads = new StorageReads();
    private final FileSystemProvider provider;
    private final AtomicReference<String> damage = new AtomicReference<>();
    private volatile BiPredicate<String, Integer> failRead;
    private volatile long readNanos;
    private volatile int chunkBytes = RandomAccessReader.DEFAULT_BUFFER_SIZE;
    private volatile boolean refusesRename;
    private volatile Predicate<Path> isFinished = file -> true;
    private volatile OpenByPath openByPath = OpenByPath.REFUSED;

    public NetworkFileSystem(FileSystem delegate)
    {
        super(delegate);
        provider = new Provider(delegate.provider());
    }

    public void failReadsWhen(@Nullable BiPredicate<String, Integer> failRead)
    {
        this.failRead = failRead;
    }

    public void setReadTime(long time, TimeUnit unit)
    {
        readNanos = unit.toNanos(time);
    }

    /** Changes a byte in one transfer of this kind of file, leaving the file itself alone. */
    public void damageNextReadOf(@Nullable String kind)
    {
        damage.set(kind);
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
     * @return {@code null} for other files than those of sstables, and otherwise the name of the component, with that of the index's kind before it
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
            if (isWritten && isOfIndex(kind) && Files.exists(file) && isFinished.test(file))
                refuse("open an existing file for writing:", file);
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
        }

        @Override
        public void checkAccess(Path path, AccessMode... modes) throws IOException
        {
            if (path instanceof NetworkPath && kindOf(path) != null)
                reads.add(StorageReads.Request.EXISTS);
            super.checkAccess(path, modes);
        }

        @Override
        public <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options) throws IOException
        {
            if (path instanceof NetworkPath && kindOf(path) != null)
                reads.add(StorageReads.Request.LENGTH);
            return super.readAttributes(path, type, options);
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

        private void record(long start, long bytes)
        {
            if (bytes <= 0)
                return;
            long nanos = readNanos;
            if (nanos > 0)
                LockSupport.parkNanos(nanos);
            reads.add(kind, start);
        }

        @Override
        public long size() throws IOException
        {
            reads.add(StorageReads.Request.LENGTH);
            return super.size();
        }

        @Override
        public int read(ByteBuffer dst) throws IOException
        {
            long start = System.nanoTime();
            int bytes = super.read(dst);
            record(start, bytes);
            return bytes;
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException
        {
            long start = System.nanoTime();
            long bytes = super.read(dsts, offset, length);
            record(start, bytes);
            return bytes;
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException
        {
            long start = System.nanoTime();
            BiPredicate<String, Integer> fail = failRead;
            if (fail != null && fail.test(kind, dst.remaining()))
                throw new IOException("Storage read failed");
            int bytes = super.read(dst, position);
            String target = damage.get();
            if (bytes > 0 && kind.equals(target) && damage.compareAndSet(target, null))
                dst.put(dst.position() - bytes, (byte) ~dst.get(dst.position() - bytes));
            record(start, bytes);
            return bytes;
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException
        {
            long start = System.nanoTime();
            long bytes = super.transferTo(position, count, target);
            record(start, bytes);
            return bytes;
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
