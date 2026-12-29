/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.compress;

import java.io.DataOutput;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.primitives.Longs;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.compression.CompressionDictionary;
import org.apache.cassandra.db.compression.CompressionDictionaryManager;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.io.util.SafeMemory;
import org.apache.cassandra.io.util.SliceDescriptor;
import org.apache.cassandra.io.util.TrackedDataInputPlus;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.Transactional;
import org.apache.cassandra.utils.concurrent.WrappedSharedCloseable;

/**
 * Holds metadata about compressed file
 * TODO extract interface ICompressionMetadata which will just provide non-resource properties
 */
public class CompressionMetadata extends WrappedSharedCloseable
{
    /**
     * This class extends Memory.LongArray in order to record the memory usage.
     */
    public static class ChunkOffsetMemory extends Memory.LongArray
    {

        public ChunkOffsetMemory(long size)
        {
            super(size);
        }

        public ChunkOffsetMemory(SafeMemory memory, long cnt)
        {
            super(memory, cnt);
        }
    }

    /**
     * Compatibility adapter for callers that construct metadata with the legacy {@link ChunkOffsetMemory} type.
     */
    private static final class LegacyChunkOffsets implements CompressionChunkOffsets
    {
        private final ChunkOffsetMemory offsets;
        private final long compressedFileLength;

        private LegacyChunkOffsets(ChunkOffsetMemory offsets, long compressedFileLength)
        {
            this.offsets = offsets;
            this.compressedFileLength = compressedFileLength;
        }

        public long get(int index)
        {
            return offsets.get(index);
        }

        public int size()
        {
            return Math.toIntExact(offsets.size());
        }

        public long offHeapMemoryUsed()
        {
            return offsets.memoryUsed();
        }

        public void addTo(Ref.IdentityCollection identities)
        {
            if (offsets.memory != null)
                identities.add(offsets.memory);
        }

        public long compressedFileLength()
        {
            return compressedFileLength;
        }

        public void close()
        {
            NATIVE_MEMORY_USAGE.addAndGet(-offsets.memoryUsed());
            offsets.close();
        }
    }

    public static final AtomicLong NATIVE_MEMORY_USAGE = new AtomicLong(0);
    /**
     * DataLength can represent either the true length of the file
     * or some shorter value, in the case we want to impose a shorter limit on readers
     * (when early opening, we want to ensure readers cannot read past fully written sections).
     * If zero copy metadata is present, this is the uncompressed length of the partial data file.
     */
    public final long dataLength;

    /**
     * Length of the compressed file in bytes. This refers to the partial file length if zero copy metadata is present.
     */
    public final long compressedFileLength;

    /**
     * Offsets of consecutive chunks in the (compressed) data file. The length of this array is equal to the number of
     * chunks. Each item is of Long type, thus 8 bytes long. Note that even if we deal with a partial data file (zero
     * copy metadata is present), we store offsets of all chunks for the original (compressed) data file.
     */
    private final CompressionChunkOffsets chunkOffsets;
    public final File chunksIndexFile;
    public final CompressionParams parameters;
    @Nullable // null when no dictionary
    private final CompressionDictionary compressionDictionary;
    private volatile ICompressor resolvedCompressor;

    /**
     * The length of the chunk in bits. The chunk length must be a power of 2, so this is the number of trailing zeros
     * in the chunk length.
     */
    private final int chunkLengthBits;

    /**
     * If we don't want to load the all offsets into memory, for example when we deal with a slice, this is the index of
     * the first offset we loaded.
     */
    private final int startChunkIndex;

    /**
     * The largest size of a chunk with its checksum, computed on the first read of a chunk.
     */
    private volatile long maxChunkSize = -1;

    public static CompressionMetadata open(File chunksIndexFile, long compressedLength, boolean hasMaxCompressedSize)
    {
        return open(chunksIndexFile, compressedLength, hasMaxCompressedSize, SliceDescriptor.NONE);
    }

    @VisibleForTesting
    public static CompressionMetadata open(File chunksIndexFile,
                                           long compressedLength,
                                           boolean hasMaxCompressedSize,
                                           @Nullable CompressionDictionaryManager compressionDictionaryManager)
    {
        return open(chunksIndexFile, compressedLength, hasMaxCompressedSize, SliceDescriptor.NONE, CompressionMetadataReaderType.READ_TIME, compressionDictionaryManager);
    }

    /**
     * Create a CompressionMetadata for encryption-only (no compression) files, i.e. files written by
     * {@link EncryptedSequentialWriter}, which carries nothing but the compression parameters (and thus the
     * encryptor).
     * <p>
     * The returned instance has no chunk offsets ({@link #hasOffsets()} and {@link #isEncryptionOnly()} return
     * respectively {@code false} and {@code true}), and its {@link #dataLength} and {@link #compressedFileLength}
     * are {@code -1}: every accessor that needs the chunk offsets ({@link #chunkFor(long)},
     * {@link #getTotalSizeForSections(Collection)}, {@link #getChunksForSections(Collection)}) throws
     * {@link IllegalStateException}. The instance is only valid together with
     * {@link org.apache.cassandra.io.util.FileHandle.Builder#encryptionOnly()}, which reads the file through an
     * {@link org.apache.cassandra.io.util.EncryptedChunkReader} and takes the lengths from the file itself.
     * It allocates no off-heap memory.
     *
     * @param compressionParams The compression parameters containing the encryptor
     * @return A CompressionMetadata instance suitable for encryption-only files
     */
    public static CompressionMetadata encryptedOnly(CompressionParams compressionParams)
    {
        int chunkLength = EncryptedSequentialWriter.CHUNK_SIZE;
        int chunkLengthBits = Integer.numberOfTrailingZeros(chunkLength);

        return new CompressionMetadata(null, // chunksIndexFile
                compressionParams,
                                       (CompressionChunkOffsets) null,
                -1L,
                -1L,
                chunkLengthBits,
                0,
                (Ref<? extends CompressionDictionary>) null);
    }

    /**
     * Reads only the header of a compression info file and returns the compression parameters, without loading any
     * chunk offsets.
     * <p>
     * Callers that need nothing but {@link CompressionParams} should use this rather than
     * {@link #open(File, long, boolean)}: it allocates no off-heap memory, opens no channel for the offsets, creates
     * no ref-counted resource to release, and reads only the first few bytes of the file.
     *
     * @param chunksIndexFile      the compression info file
     * @param hasMaxCompressedSize whether the file stores the max compressed length, i.e.
     *                             {@code descriptor.version.hasMaxCompressedLength()}. Passing the wrong value
     *                             misaligns the stream for everything that follows the parameters.
     * @param readerType           {@link CompressionMetadataReaderType#WRITE_TIME} when the file is read while the
     *                             sstable is still being written and may not have been uploaded to remote storage yet
     */
    public static CompressionParams readCompressionParams(File chunksIndexFile, boolean hasMaxCompressedSize,
                                                          CompressionMetadataReaderType readerType)
    {
        try (FileInputStreamPlus inputStream = openInputStream(chunksIndexFile, readerType))
        {
            return readParams(new TrackedDataInputPlus(inputStream), hasMaxCompressedSize);
        }
        catch (FileNotFoundException | NoSuchFileException e)
        {
            throw new RuntimeException(e);
        }
        catch (IOException e)
        {
            throw new CorruptSSTableException(e, chunksIndexFile);
        }
    }

    /**
     * Reads the parameters section of a compression info file, leaving the stream positioned just after it.
     */
    private static CompressionParams readParams(TrackedDataInputPlus stream, boolean hasMaxCompressedSize) throws IOException
    {
        String compressorName = stream.readUTF();
        int optionCount = stream.readInt();
        if (optionCount < 0)
            throw new IOException("Invalid compression option count " + optionCount);
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < optionCount; ++i)
        {
            String key = stream.readUTF();
            String value = stream.readUTF();
            options.put(key, value);
        }
        int chunkLength = stream.readInt();
        int maxCompressedSize = Integer.MAX_VALUE;
        if (hasMaxCompressedSize)
            maxCompressedSize = stream.readInt();

        try
        {
            return new CompressionParams(compressorName, chunkLength, maxCompressedSize, options);
        }
        catch (ConfigurationException e)
        {
            throw new RuntimeException("Cannot create CompressionParams for stored parameters", e);
        }
    }

    @VisibleForTesting
    public static CompressionMetadata open(File chunksIndexFile, long compressedLength, boolean hasMaxCompressedSize, SliceDescriptor sliceDescriptor)
    {
        return open(chunksIndexFile, compressedLength, hasMaxCompressedSize, sliceDescriptor, CompressionMetadataReaderType.READ_TIME);
    }

    /**
     * Same as {@link #open(File, long, boolean, SliceDescriptor)} but with an explicit reader type. Pass
     * {@link CompressionMetadataReaderType#WRITE_TIME} when the compression info file is read while the sstable is
     * still being written: in CNDB the file may not have been uploaded to remote storage yet, so it has to be read
     * through {@link org.apache.cassandra.io.storage.StorageProvider#writeTimeReadFileChannelFor(File)} rather than
     * through a plain local channel.
     */
    public static CompressionMetadata open(File chunksIndexFile, long compressedLength, boolean hasMaxCompressedSize,
                                           SliceDescriptor sliceDescriptor, CompressionMetadataReaderType readerType)
    {
        return open(chunksIndexFile, compressedLength, hasMaxCompressedSize, sliceDescriptor, readerType, null);
    }

    public static CompressionMetadata open(File chunksIndexFile, long compressedLength, boolean hasMaxCompressedSize,
                                           SliceDescriptor sliceDescriptor, CompressionMetadataReaderType readerType,
                                           @Nullable CompressionDictionaryManager compressionDictionaryManager)
    {
        long uncompressedOffset = sliceDescriptor.exists() ? sliceDescriptor.sliceStart : 0;
        long uncompressedLength = sliceDescriptor.exists() ? sliceDescriptor.dataEnd - sliceDescriptor.sliceStart : -1;

        CompressionParams parameters;
        long dataLength;
        CompressionChunkOffsets chunkOffsets = null;
        long compressedFileLength;
        int chunkLengthBits;
        int startChunkIndex;
        Ref<? extends CompressionDictionary> compressionDictionaryRef = null;

        try (FileInputStreamPlus inputStream = openInputStream(chunksIndexFile, readerType))
        {
            TrackedDataInputPlus stream = new TrackedDataInputPlus(inputStream);
            parameters = readParams(stream, hasMaxCompressedSize);
            int chunkLength = parameters.chunkLength();

            if (compressedLength < 0)
            {
                // This is a request to only read the encryption configuration. Do not read the chunk offsets.
                return encryptedOnly(parameters);
            }

            assert Integer.bitCount(chunkLength) == 1;
            chunkLengthBits = Integer.numberOfTrailingZeros(chunkLength);
            long readDataLength = stream.readLong();
            dataLength = uncompressedLength >= 0 ? uncompressedLength : readDataLength;

            startChunkIndex = Math.toIntExact(uncompressedOffset >> chunkLengthBits);
            assert uncompressedOffset == (long) startChunkIndex << chunkLengthBits;

            final int chunkCount;
            try
            {
                chunkCount = stream.readInt();
                if (chunkCount < 0)
                    throw new IOException("Compressed file with a negative chunk count encountered: " + chunksIndexFile);
            }
            catch (IOException e)
            {
                throw new FSReadError(e, chunksIndexFile.toPath());
            }

            long offsetsStart = stream.getBytesRead();
            if (offsetsStart + chunkCount * 8L > inputStream.getChannel().size())
                throw new IOException(String.format("%d chunks do not fit in the file", chunkCount));
            // the writer adds an empty chunk at the end when it is synced after writing its last chunk
            long dataChunks = (readDataLength + chunkLength - 1) >> chunkLengthBits;
            if (readDataLength < 0 || chunkCount < dataChunks || chunkCount > dataChunks + 1)
                throw new IOException(String.format("%d chunks of %d bytes do not match %d bytes of data", chunkCount, chunkLength, readDataLength));

            int endChunkIndex = Math.toIntExact((uncompressedOffset + dataLength - 1) >> chunkLengthBits) + 1;
            chunkOffsets = CompressionChunkOffsetsFactory.instance.getInstance(chunksIndexFile,
                                                                                stream,
                                                                                offsetsStart,
                                                                                startChunkIndex,
                                                                                endChunkIndex,
                                                                                chunkCount,
                                                                                compressedLength,
                                                                                readerType);
            compressedFileLength = chunkOffsets.compressedFileLength();

            // offsets that are not in memory are read lazily, and not checked here
            if (chunkOffsets instanceof CompressionChunkOffsets.InMemory)
                checkChunkOffsets(chunksIndexFile, chunkOffsets, startChunkIndex, parameters);

            // the compression dictionary, if any, follows the chunk offsets
            stream.skipBytesFully(Math.toIntExact(offsetsStart + (long) chunkCount * Long.BYTES - stream.getBytesRead()));
            compressionDictionaryRef = CompressionDictionary.deserialize(stream, compressionDictionaryManager);
        }
        catch (FileNotFoundException | NoSuchFileException e)
        {
            throw new RuntimeException(e);
        }
        catch (IOException e)
        {
            releaseOnFailedOpen(e, chunkOffsets, compressionDictionaryRef);
            throw new CorruptSSTableException(e, chunksIndexFile);
        }
        catch (Throwable t)
        {
            releaseOnFailedOpen(t, chunkOffsets, compressionDictionaryRef);
            throw t;
        }

        return new CompressionMetadata(chunksIndexFile, parameters, chunkOffsets, dataLength, compressedFileLength, chunkLengthBits, startChunkIndex, compressionDictionaryRef);
    }

    /**
     * Reading the dictionary, which follows the chunk offsets, or closing the stream can fail after the offsets were
     * opened and the dictionary was referenced.
     */
    private static void releaseOnFailedOpen(Throwable failure,
                                            @Nullable CompressionChunkOffsets chunkOffsets,
                                            @Nullable Ref<? extends CompressionDictionary> compressionDictionaryRef)
    {
        if (compressionDictionaryRef != null)
            Throwables.closeNonNullAndAddSuppressed(failure, compressionDictionaryRef::release);
        Throwables.closeNonNullAndAddSuppressed(failure, chunkOffsets);
    }

    /**
     * @return the largest size of a chunk with its checksum: twice the larger of the chunk length and the compressor's
     * buffer length, which leaves room for compressors whose output can exceed their initial buffer length, plus the
     * checksum, and at most an int plus the checksum. The buffer length of an encryptor is not used because it needs
     * the current encryption key.
     */
    private static long maxChunkSize(File chunksIndexFile, CompressionParams parameters)
    {
        long maxChunkSize = Integer.MAX_VALUE + 4L;
        ICompressor compressor = parameters.getSstableCompressor();
        if (compressor.encryptionOnly() != null)
            return maxChunkSize;

        try
        {
            return Math.min(maxChunkSize, 2L * Math.max(parameters.chunkLength(), compressor.initialCompressedBufferLength(parameters.chunkLength())) + 4);
        }
        catch (IllegalArgumentException e)
        {
            throw new CorruptSSTableException(new IOException(String.format("Corrupted Index File %s: invalid chunk length %d.", chunksIndexFile.path(), parameters.chunkLength()), e), chunksIndexFile);
        }
    }

    /**
     * Checks that the first chunk of the file starts at offset 0, or the first chunk of a slice at a positive offset,
     * and that every chunk, the last one ending at the end of the data file, is at least as large as its checksum and
     * at most {@link #maxChunkSize}.
     */
    private static void checkChunkOffsets(File chunksIndexFile, CompressionChunkOffsets chunkOffsets, int startChunkIndex, CompressionParams parameters)
    {
        int chunkCount = chunkOffsets.size();
        if (chunkCount == 0)
            return;

        long maxChunkSize = maxChunkSize(chunksIndexFile, parameters);
        String error = null;
        if (startChunkIndex == 0 ? chunkOffsets.get(0) != 0 : chunkOffsets.get(0) < 0)
            error = String.format("first chunk at offset %d", chunkOffsets.get(0));
        for (int i = 0; error == null && i < chunkCount; i++)
        {
            long end = i == chunkCount - 1 ? chunkOffsets.get(0) + chunkOffsets.compressedFileLength() : chunkOffsets.get(i + 1);
            long size = end - chunkOffsets.get(i);
            // the size includes the 4 bytes of the checksum
            if (end < chunkOffsets.get(i) || size < 4 || size > maxChunkSize)
                error = String.format("chunk %d has a size of %d bytes", startChunkIndex + i, size);
        }

        if (error != null)
            throw new CorruptSSTableException(new IOException(String.format("Corrupted Index File %s: %s.", chunksIndexFile.path(), error)), chunksIndexFile);
    }

    private static FileInputStreamPlus openInputStream(File chunksIndexFile, CompressionMetadataReaderType readerType) throws IOException
    {
        if (readerType == CompressionMetadataReaderType.WRITE_TIME)
            return new FileInputStreamPlus(StorageProvider.instance.writeTimeReadFileChannelFor(chunksIndexFile), chunksIndexFile);
        return chunksIndexFile.newInputStream();
    }

    // Do not call this constructor from outside this class file, except in tests.
    // Within this class, use the static open() method or the Writer.open() method instead.
    @VisibleForTesting
    public CompressionMetadata(File chunksIndexFile,
                               CompressionParams parameters,
                               ChunkOffsetMemory chunkOffsets,
                               long dataLength,
                               long compressedFileLength,
                               int chunkLengthBits,
                               int startChunkIndex,
                               CompressionDictionary compressionDictionary)
    {
        this(chunksIndexFile,
             parameters,
             new LegacyChunkOffsets(chunkOffsets, compressedFileLength),
             dataLength,
             compressedFileLength,
             chunkLengthBits,
             startChunkIndex,
             compressionDictionary);
    }

    private CompressionMetadata(File chunksIndexFile,
                                CompressionParams parameters,
                                CompressionChunkOffsets chunkOffsets,
                                long dataLength,
                                long compressedFileLength,
                                int chunkLengthBits,
                                int startChunkIndex,
                                @Nullable CompressionDictionary compressionDictionary)
    {
        this(chunksIndexFile, parameters, chunkOffsets, dataLength, compressedFileLength, chunkLengthBits, startChunkIndex,
             tryRef(chunkOffsets, compressionDictionary));
    }

    /**
     * @param compressionDictionaryRef reference to the dictionary the data file was compressed with, null when there is
     *                                 none; it is released once this instance and all its copies are closed
     */
    private CompressionMetadata(File chunksIndexFile,
                                CompressionParams parameters,
                                CompressionChunkOffsets chunkOffsets,
                                long dataLength,
                                long compressedFileLength,
                                int chunkLengthBits,
                                int startChunkIndex,
                                @Nullable Ref<? extends CompressionDictionary> compressionDictionaryRef)
    {
        // Build array with chunkOffsets and a wrapper that releases dictionary ref
        super(buildCloseableArray(chunkOffsets, compressionDictionaryRef));
        this.chunksIndexFile = chunksIndexFile;
        this.parameters = parameters;
        this.dataLength = dataLength;
        this.compressedFileLength = compressedFileLength;
        this.chunkOffsets = chunkOffsets;
        this.chunkLengthBits = chunkLengthBits;
        this.startChunkIndex = startChunkIndex;
        this.compressionDictionary = compressionDictionaryRef == null ? null : compressionDictionaryRef.get();
    }

    @Nullable
    private static Ref<? extends CompressionDictionary> tryRef(@Nullable CompressionChunkOffsets chunkOffsets, @Nullable CompressionDictionary dictionary)
    {
        if (dictionary == null)
            return null;

        Ref<? extends CompressionDictionary> dictRef = dictionary.tryRef();
        if (dictRef == null)
        {
            // Close chunkOffsets before throwing to prevent resource leak.
            // The CompressionMetadata constructor will not complete if we throw here,
            // so we must clean up resources that were passed in.
            if (chunkOffsets != null)
                chunkOffsets.close();
            throw new IllegalStateException("Failed to acquire reference to compression dictionary");
        }

        return dictRef;
    }

    private static AutoCloseable[] buildCloseableArray(@Nullable CompressionChunkOffsets chunkOffsets, @Nullable Ref<? extends CompressionDictionary> dictRef)
    {
        if (dictRef == null)
            return chunkOffsets != null ? new AutoCloseable[] { chunkOffsets } : new AutoCloseable[] {};

        return chunkOffsets != null ? new AutoCloseable[] { chunkOffsets, dictRef::release } : new AutoCloseable[] { dictRef::release };
    }

    /**
     * Copy constructor for creating shared copies via sharedCopy().
     * <br>
     * This uses the WrappedSharedCloseable pattern where all copies share the same
     * underlying resources (chunkOffsets Memory and dictionary reference). The super()
     * call increments the shared reference count, and resources are only released when
     * the last copy is closed.
     * <br>
     * Reference counting behavior:
     * - Original CompressionMetadata acquires 1 dictionary reference (in buildCloseableArray)
     * - All copies share that reference (via super(copy) incrementing shared ref count)
     * - When last copy closes, WrappedSharedCloseable.Tidy releases the reference once
     */
    private CompressionMetadata(CompressionMetadata copy)
    {
        super(copy);
        this.chunksIndexFile = copy.chunksIndexFile;
        this.parameters = copy.parameters;
        this.dataLength = copy.dataLength;
        this.compressedFileLength = copy.compressedFileLength;
        this.chunkOffsets = copy.chunkOffsets;
        this.chunkLengthBits = copy.chunkLengthBits;
        this.startChunkIndex = copy.startChunkIndex;
        this.compressionDictionary = copy.compressionDictionary;
        this.resolvedCompressor = copy.resolvedCompressor;
    }

    public static long nativeMemoryAllocated()
    {
        return NATIVE_MEMORY_USAGE.get();
    }

    public ICompressor compressor()
    {
        ICompressor result = resolvedCompressor;
        if (result != null)
            return result;

        synchronized (this)
        {
            result = resolvedCompressor;
            if (result == null)
            {
                result = resolveCompressor(parameters.getSstableCompressor(), compressionDictionary);
                resolvedCompressor = result;
            }
            return result;
        }
    }

    /**
     * @return dictionary the data file was compressed with, null when it was written without one
     */
    @Nullable
    public CompressionDictionary compressionDictionary()
    {
        return compressionDictionary;
    }

    /**
     * @param compressor compressor of the compression parameters data was compressed with
     * @param dictionary dictionary the data was compressed with, referenced while the returned compressor is in use;
     *                   null when it was compressed without one
     * @return compressor which decompresses the data
     */
    public static ICompressor resolveCompressor(ICompressor compressor, @Nullable CompressionDictionary dictionary)
    {
        if (dictionary == null)
            return compressor;

        // When the attached dictionary can be consumed by the current dictionary compressor
        if (compressor instanceof IDictionaryCompressor)
        {
            IDictionaryCompressor dictionaryCompressor = (IDictionaryCompressor) compressor;
            if (dictionaryCompressor.canConsumeDictionary(dictionary))
                return dictionaryCompressor.getOrCopyWithDictionary(dictionary);
        }

        // When the current compressor is not compatible with the dictionary. It could happen in the read path when:
        // 1. The current compressor is not a dictionary compressor, but there is dictionary attached
        // 2. The current dictionary compressor is a different type, e.g. table schema is changed
        // In those cases, we should get the compatible dictionary compressor based on the dictionary
        return dictionary.kind().createCompressor(dictionary);
    }

    public int chunkLength()
    {
        return parameters.chunkLength();
    }

    public int maxCompressedLength()
    {
        return parameters.maxCompressedLength();
    }

    /**
     * Returns the amount of memory in bytes used off heap.
     * @return the amount of memory in bytes used off heap
     */
    public long offHeapSize()
    {
        return chunkOffsets != null ? chunkOffsets.offHeapMemoryUsed() : 0;
    }

    /**
     * @return {@code true} if this metadata has at least one chunk offset; {@code false} for an
     * {@link #encryptedOnly(CompressionParams) encryption-only} instance, which has none, and for the metadata of an
     * empty compressed file
     */
    public boolean hasOffsets()
    {
        return chunkOffsets != null && chunkOffsets.size() > 0;
    }

    /**
     * @return the number of chunk offsets; 0 for an encryption-only instance
     */
    @VisibleForTesting
    public int chunkCount()
    {
        return chunkOffsets != null ? chunkOffsets.size() : 0;
    }

    /**
     * @return {@code true} if this is an {@link #encryptedOnly(CompressionParams) encryption-only} instance, which
     * carries only the compression parameters: no chunk offsets and no lengths
     */
    public boolean isEncryptionOnly()
    {
        return chunkOffsets == null;
    }

    private void checkOffsets()
    {
        if (chunkOffsets == null)
            throw new IllegalStateException("encryption-only compression metadata has no chunk offsets");
    }

    @Override
    public void addTo(Ref.IdentityCollection identities)
    {
        super.addTo(identities);
        if (chunkOffsets != null)
            chunkOffsets.addTo(identities);
        // Note: compressionDictionary ref is managed by WrappedSharedCloseable,
        // so it's already tracked through the parent's identity collection
    }

    @Override
    public CompressionMetadata sharedCopy()
    {
        return new CompressionMetadata(this);
    }

    /**
     * Get a chunk of compressed data (offset, length) corresponding to given position
     *
     * @param uncompressedDataPosition Position in the uncompressed data. If we deal with a slice, this is the position
     *                                 in the original uncompressed data.
     * @return A pair of chunk offset and length. If we deal with a slice, the chunk offset refers to the position in
     * the compressed slice.
     */
    public Chunk chunkFor(long uncompressedDataPosition)
    {
        checkOffsets();
        int chunkIdx = chunkIndex(uncompressedDataPosition);
        return chunk(chunkIdx);
    }

    private Chunk chunk(long chunkOffset, long nextChunkOffset)
    {
        // offsets that are read lazily are not checked when the metadata is opened
        if (maxChunkSize < 0)
            maxChunkSize = maxChunkSize(chunksIndexFile, parameters);
        if (chunkOffset < 0 || nextChunkOffset < chunkOffset || nextChunkOffset - chunkOffset < 4 || nextChunkOffset - chunkOffset > maxChunkSize)
            throw new CorruptSSTableException(new IOException(String.format("Corrupted Index File %s: chunk at offset %d ends at %d.", chunksIndexFile.path(), chunkOffset, nextChunkOffset)), chunksIndexFile);
        return new Chunk(chunkOffset, Math.toIntExact(nextChunkOffset - chunkOffset - 4)); // "4" bytes reserved for checksum
    }

    private Chunk chunk(int chunkIdx)
    {
        long chunkOffset = chunkOffset(chunkIdx);
        long nextChunkOffset = nextChunkOffset(chunkIdx);
        return chunk(chunkOffset, nextChunkOffset);
    }

    private long nextChunkOffset(int chunkIdx)
    {
        if (chunkIdx == chunkOffsets.size() - 1)
            return compressedFileLength + chunkOffsets.get(0);
        return chunkOffset(chunkIdx + 1);
    }

    private long chunkOffset(int chunkIdx)
    {
        if (chunkIdx >= chunkOffsets.size())
            throw new CorruptSSTableException(new EOFException(String.format("Chunk %d out of bounds: %d", chunkIdx, chunkOffsets.size())), chunksIndexFile);

        return chunkOffsets.get(chunkIdx);
    }

    private int chunkIndex(long uncompressedDataPosition)
    {
        return Math.toIntExact(uncompressedDataPosition >> chunkLengthBits) - startChunkIndex;
    }

    /**
     * Searches for the chunk with the given offset and returns the offset of uncompressed data for the found chunk.
     * @param chunkOffset exact chunk offset to search for; if we deal with a slice this is a chunk offset
     *                    in the original compressed file
     * @return offset of uncompressed data for the found chunk; if we deal with a slice this is the offset
     * in the original uncompressed data
     * @throws IllegalArgumentException if no chunk with the given offset is found
     */
    public long getDataOffsetForChunkOffset(long chunkOffset)
    {
        if (!hasOffsets())
            return chunkOffset;

        int l = 0;
        int h = chunkOffsets.size() - 1;
        int idx;
        long offset;

        while (l <= h)
        {
            idx = (l + h) >>> 1;
            offset = chunkOffsets.get(idx);

            if (offset < chunkOffset)
                l = idx + 1;
            else if (offset > chunkOffset)
                h = idx - 1;
            else
                return ((long) idx + startChunkIndex) << chunkLengthBits;
        }

        throw new IllegalArgumentException("No chunk with offset " + chunkOffset);
    }

    /**
     * @param sections Collection of sections in uncompressed file. Should not contain sections that overlap each other.
     * @return Total chunk size in bytes for given sections including checksum.
     */
    public long getTotalSizeForSections(Collection<SSTableReader.PartitionPositionBounds> sections)
    {
        checkOffsets();

        long size = 0;
        int lastIncludedChunkIdx = -1;
        for (SSTableReader.PartitionPositionBounds section : sections)
        {
            int sectionStartIdx = Math.max(chunkIndex(section.lowerPosition), lastIncludedChunkIdx + 1);
            int sectionEndIdx = chunkIndex(section.upperPosition - 1); // we need to include the last byte of the seciont but not the upper position (which is excludded)

            for (int idx = sectionStartIdx; idx <= sectionEndIdx; idx++)
            {
                long chunkOffset = chunkOffset(idx);
                long nextChunkOffset = nextChunkOffset(idx);
                size += nextChunkOffset - chunkOffset;
            }
            lastIncludedChunkIdx = sectionEndIdx;
        }
        return size;
    }

    /**
     * @param sections Collection of sections in uncompressed data. If we deal with a slice, the sections refer to the
     *                 positions in the original uncompressed data.
     * @return Array of chunks which corresponds to given sections of uncompressed file, sorted by chunk offset.
     * Note that if we deal with a slice, the chunk offsets refer to the positions in the compressed slice.
     */
    public Chunk[] getChunksForSections(Collection<SSTableReader.PartitionPositionBounds> sections)
    {
        checkOffsets();

        // use SortedSet to eliminate duplicates and sort by chunk offset
        SortedSet<Chunk> offsets = new TreeSet<>((o1, o2) -> Longs.compare(o1.offset, o2.offset));

        for (SSTableReader.PartitionPositionBounds section : sections)
        {
            int sectionStartIdx = chunkIndex(section.lowerPosition);
            int sectionEndIdx = chunkIndex(section.upperPosition - 1); // we need to include the last byte of the seciont but not the upper position (which is excludded)

            for (int idx = sectionStartIdx; idx <= sectionEndIdx; idx++)
                offsets.add(chunk(idx));
        }

        return offsets.toArray(new Chunk[offsets.size()]);
    }

    public static class Writer extends Transactional.AbstractTransactional implements Transactional
    {
        // path to the file
        private final CompressionParams parameters;
        private final File file;
        private int maxCount = 100;
        private SafeMemory offsets;
        private int count = 0;

        private final boolean hasMaxCompressedLength;

        // provided by user when setDescriptor
        private long dataLength, chunkCount;
        @Nullable
        private final CompressionDictionary compressionDictionary;
        @Nullable // Reference to keep dictionary alive during write
        private Ref<? extends CompressionDictionary> compressionDictionaryRef;

        private Writer(CompressionParams parameters, File file, @Nullable Ref<? extends CompressionDictionary> compressionDictionaryRef,
                       boolean hasMaxCompressedLength)
        {
            this.parameters = parameters;
            this.file = file;
            this.hasMaxCompressedLength = hasMaxCompressedLength;
            offsets = new SafeMemory(maxCount * 8L);
            NATIVE_MEMORY_USAGE.addAndGet(offsets.size());
            this.compressionDictionary = compressionDictionaryRef == null ? null : compressionDictionaryRef.get();
            // keeps the dictionary alive during SSTable write
            this.compressionDictionaryRef = compressionDictionaryRef;
        }

        /**
         * Creates a new Writer for compression metadata.
         *
         * @param compressionDictionaryRef reference to the dictionary the data is compressed with, null when there is
         *                                 none; the writer takes it over and releases it on commit or abort, unless
         *                                 this method throws
         */
        public static Writer open(CompressionParams parameters,
                                  File file,
                                  @Nullable Ref<? extends CompressionDictionary> compressionDictionaryRef)
        {
            return open(parameters, file, compressionDictionaryRef, true);
        }

        /** @param hasMaxCompressedLength false for big {@code m*}, whose chunks are all compressed */
        public static Writer open(CompressionParams parameters,
                                  File file,
                                  @Nullable Ref<? extends CompressionDictionary> compressionDictionaryRef,
                                  boolean hasMaxCompressedLength)
        {
            // the one check that every chunk is compressed: a chunk stored uncompressed would be unreadable
            Preconditions.checkArgument(hasMaxCompressedLength || parameters.maxCompressedLength() == Integer.MAX_VALUE,
                                        "a compression info without a maximum compressed length requires every " +
                                        "chunk compressed, found a maximum of %s", parameters.maxCompressedLength());
            return new Writer(parameters, file, compressionDictionaryRef, hasMaxCompressedLength);
        }

        public void addOffset(long offset)
        {
            if (count == maxCount)
            {
                SafeMemory newOffsets = offsets.copy((maxCount *= 2L) * 8L);
                NATIVE_MEMORY_USAGE.addAndGet(newOffsets.size() - offsets.size());
                offsets.close();
                offsets = newOffsets;
            }
            offsets.setLong(8L * count++, offset);
        }

        private void writeHeader(DataOutput out, long dataLength, int chunks)
        {
            try
            {
                out.writeUTF(CompressionParams.prepareCompressorName(parameters.getSstableCompressor().getClass()));
                out.writeInt(parameters.getOtherOptions().size());
                for (Map.Entry<String, String> entry : parameters.getOtherOptions().entrySet())
                {
                    out.writeUTF(entry.getKey());
                    out.writeUTF(entry.getValue());
                }

                // store the length of the chunk
                out.writeInt(parameters.chunkLength());
                if (hasMaxCompressedLength)
                    out.writeInt(parameters.maxCompressedLength());
                // store position and reserve a place for uncompressed data length and chunks count
                out.writeLong(dataLength);
                out.writeInt(chunks);
            }
            catch (IOException e)
            {
                throw new FSWriteError(e, file);
            }
        }

        private void writeCompressionDictionary(DataOutput out)
        {
            if (compressionDictionary == null)
                return;

            try
            {
                compressionDictionary.serialize(out);
            }
            catch (IOException e)
            {
                throw new FSWriteError(e, file);
            }
        }

        // we've written everything; wire up some final metadata state
        public Writer finalizeLength(long dataLength, int chunkCount)
        {
            this.dataLength = dataLength;
            this.chunkCount = chunkCount;
            return this;
        }

        @Override
        public void doPrepare()
        {
            assert chunkCount == count;

            // finalize the size of memory used if it won't now change;
            // unnecessary if already correct size
            if (offsets.size() != count * 8L)
            {
                SafeMemory tmp = offsets;
                if (count > 0)
                {
                    offsets = offsets.copy(count * 8L);
                    NATIVE_MEMORY_USAGE.addAndGet(offsets.size() - tmp.size());
                }
                else
                {
                    offsets = null;
                    NATIVE_MEMORY_USAGE.addAndGet(-tmp.size());
                }
                tmp.free();
            }

            // flush the data to disk
            try (FileOutputStreamPlus out = file.newOutputStream(File.WriteMode.OVERWRITE))
            {
                writeHeader(out, dataLength, count);
                for (int i = 0; i < count; i++)
                    out.writeLong(offsets.getLong(i * 8L));

                writeCompressionDictionary(out);
                out.flush();
                out.sync();
            }
            catch (FileNotFoundException | NoSuchFileException fnfe)
            {
                throw new RuntimeException(fnfe);
            }
            catch (IOException e)
            {
                throw new FSWriteError(e, file);
            }
        }

        public CompressionMetadata open(long dataLength, long compressedLength)
        {
            SafeMemory tOffsets = this.offsets.sharedCopy();

            // calculate how many entries we need, if our dataLength is truncated
            int tCount = (int) (dataLength / parameters.chunkLength());
            if (dataLength % parameters.chunkLength() != 0)
                tCount++;

            assert tCount > 0;
            // grab our actual compressed length from the next offset from our the position we're opened to
            if (tCount < this.count)
                compressedLength = tOffsets.getLong(tCount * 8L);

            Memory.LongArray memory = new Memory.LongArray(tOffsets, tCount);
            // the compression dictionary, if any, follows the chunk offsets
            long dictionaryLength = compressionDictionary == null ? 0 : compressionDictionary.serializedSize();
            long offsetsStart = file.length() - (long) this.count * Long.BYTES - dictionaryLength;
            boolean isCompressionInfoWritten = file.length() > 0;
            if (isCompressionInfoWritten)
                Preconditions.checkArgument(offsetsStart >= 0, "Expected non-negative offsets start but got %s", offsetsStart);

            try
            {
                CompressionChunkOffsets chunkOffsets = CompressionChunkOffsetsFactory.instance.getInstanceOnWriterComplete(file,
                                                                                                                            memory,
                                                                                                                            offsetsStart,
                                                                                                                            0,
                                                                                                                            tCount,
                                                                                                                            tCount,
                                                                                                                            compressedLength,
                                                                                                                            isCompressionInfoWritten);
                return new CompressionMetadata(file,
                                               parameters,
                                               chunkOffsets,
                                               dataLength,
                                               compressedLength,
                                               Integer.numberOfTrailingZeros(parameters.chunkLength()),
                                               0,
                                               compressionDictionary);
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        /**
         * Get a chunk offset by its index.
         *
         * @param chunkIndex Index of the chunk.
         *
         * @return offset of the chunk in the compressed file.
         */
        public long chunkOffsetBy(int chunkIndex)
        {
            return offsets.getLong(chunkIndex * 8L);
        }

        /**
         * Reset the writer so that the next chunk offset written will be the
         * one of {@code chunkIndex}.
         *
         * @param chunkIndex the next index to write
         */
        public void resetAndTruncate(int chunkIndex)
        {
            count = chunkIndex;
        }

        @Override
        protected Throwable doPostCleanup(Throwable failed)
        {
            if (offsets != null)
            {
                NATIVE_MEMORY_USAGE.addAndGet(-offsets.size());
                return offsets.close(failed);
            }
            return failed;
        }

        @Override
        protected Throwable doCommit(Throwable accumulate)
        {
            // Release the dictionary reference after successful write
            if (compressionDictionaryRef != null)
            {
                compressionDictionaryRef.release();
                compressionDictionaryRef = null;
            }
            return accumulate;
        }

        @Override
        protected Throwable doAbort(Throwable accumulate)
        {
            // Release the dictionary reference
            if (compressionDictionaryRef != null)
            {
                compressionDictionaryRef.release();
                compressionDictionaryRef = null;
            }
            return accumulate;
        }
    }

    /**
     * Holds offset and length of the file chunk
     */
    public static class Chunk
    {
        public static final IVersionedSerializer<Chunk> serializer = new ChunkSerializer();

        public final long offset;
        public final int length;

        public Chunk(long offset, int length)
        {
            assert(length >= 0);

            this.offset = offset;
            this.length = length;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;

            Chunk chunk = (Chunk) o;
            return length == chunk.length && offset == chunk.offset;
        }

        @Override
        public int hashCode()
        {
            int result = (int) (offset ^ (offset >>> 32));
            result = 31 * result + length;
            return result;
        }

        @Override
        public String toString()
        {
            return String.format("Chunk<offset: %d, length: %d>", offset, length);
        }

        /**
         * @return the end of the chunk in the file, including the checksum
         */
        public long chunkEnd()
        {
            return offset + length + 4;
        }
    }

    static class ChunkSerializer implements IVersionedSerializer<Chunk>
    {
        @Override
        public void serialize(Chunk chunk, DataOutputPlus out, int version) throws IOException
        {
            out.writeLong(chunk.offset);
            out.writeInt(chunk.length);
        }

        @Override
        public Chunk deserialize(DataInputPlus in, int version) throws IOException
        {
            return new Chunk(in.readLong(), in.readInt());
        }

        @Override
        public long serializedSize(Chunk chunk, int version)
        {
            long size = TypeSizes.sizeof(chunk.offset);
            size += TypeSizes.sizeof(chunk.length);
            return size;
        }
    }
}
