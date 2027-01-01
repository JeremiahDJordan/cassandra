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

import java.io.Closeable;
import java.io.IOException;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.PageChecksumsOutput;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Long-lived format JA output session holding sequential writers for {@code TERMS_DATA}, {@code POSTING_LISTS},
 * optional {@code POSTING_POSITIONS} (created lazily only when positions are written for external or
 * multi-occurrence inline lists) and optional {@code DOC_LENGTHS} across all segments of an index build, streaming per-page
 * {@link java.util.zip.CRC32C} checksums into {@link IndexComponentType#PAGE_CHECKSUMS} on {@link #finish()}.
 */
@NotThreadSafe
public final class V10IndexOutputs implements Closeable
{
    public static final String PAGE_CHECKSUMS_META_NAME = "PageChecksums";

    @FunctionalInterface
    public interface Provider
    {
        V10IndexOutputs get() throws IOException;
    }

    public static final class FileLengths
    {
        public final long termsLength;
        public final long postingsLength;
        public final long positionsLength;
        public final long docLengthsLength;

        public FileLengths(long termsLength, long postingsLength, long positionsLength, long docLengthsLength)
        {
            this.termsLength = termsLength;
            this.postingsLength = postingsLength;
            this.positionsLength = positionsLength;
            this.docLengthsLength = docLengthsLength;
        }

        /**
         * @return the number of the first checksum of {@code DOC_LENGTHS}
         */
        long firstDocLengthsPage()
        {
            return (termsLength + postingsLength + positionsLength) >>> PageChecksums.PAGE_SHIFT;
        }

        long checksumsLength()
        {
            return PageChecksums.Writer.bytes(firstDocLengthsPage() + PageChecksums.pageCount(docLengthsLength));
        }
    }

    private final IndexComponents.ForWrite components;
    private final int maxInMemoryChecksums;
    private final PageChecksums.Output termsOutput;
    private final PageChecksums.Output postingsOutput;
    @Nullable
    private PageChecksums.Output positionsOutput;
    @Nullable
    private PageChecksumsOutput docLengthsOutput;

    private long termsLength;
    private long postingsLength;
    private long positionsLength;
    private long docLengthsLength;
    private boolean finished;
    private boolean aborted;

    public V10IndexOutputs(IndexComponents.ForWrite components) throws IOException
    {
        this(components, PageChecksums.DEFAULT_MAX_IN_MEMORY_CHECKSUMS);
    }

    @VisibleForTesting
    public V10IndexOutputs(IndexComponents.ForWrite components, int maxInMemoryChecksums) throws IOException
    {
        this.components = components;
        this.maxInMemoryChecksums = maxInMemoryChecksums;
        PageChecksums.Output terms = null;
        PageChecksums.Output postings = null;
        try
        {
            SequentialWriter termsSeq = components.addOrGet(IndexComponentType.TERMS_DATA).openUnchecksummedOutput();
            terms = new PageChecksums.Output(termsSeq, () -> components.tmpFileFor("terms_page_checksums"), maxInMemoryChecksums);
            SequentialWriter postingsSeq = components.addOrGet(IndexComponentType.POSTING_LISTS).openUnchecksummedOutput();
            postings = new PageChecksums.Output(postingsSeq, () -> components.tmpFileFor("postings_page_checksums"), maxInMemoryChecksums);
        }
        catch (Throwable t)
        {
            if (postings != null)
                postings.abort();
            if (terms != null)
                terms.abort();
            throw t;
        }
        this.termsOutput = terms;
        this.postingsOutput = postings;
    }

    public IndexComponents.ForWrite components()
    {
        return components;
    }

    public Version version()
    {
        return components.version();
    }

    public PageChecksums.Output termsOutput()
    {
        return termsOutput;
    }

    public PageChecksums.Output postingsOutput()
    {
        return postingsOutput;
    }

    /**
     * Lazily creates and returns the {@code POSTING_POSITIONS} output on first position write for
     * external or multi-occurrence inline lists.
     */
    public PageChecksums.Output positionsOutput() throws IOException
    {
        if (finished || aborted)
            throw new IllegalStateException("V10IndexOutputs is already closed");
        if (positionsOutput == null)
        {
            SequentialWriter posSeq = components.addOrGet(IndexComponentType.POSTING_POSITIONS).openUnchecksummedOutput();
            positionsOutput = new PageChecksums.Output(posSeq, () -> components.tmpFileFor("positions_page_checksums"), maxInMemoryChecksums);
        }
        return positionsOutput;
    }

    public boolean hasPositionsOutput()
    {
        return positionsOutput != null;
    }

    /**
     * Creates the {@code DOC_LENGTHS} output on the first call. It has a header and footer for each segment.
     */
    public PageChecksumsOutput docLengthsOutput() throws IOException
    {
        if (finished || aborted)
            throw new IllegalStateException("V10IndexOutputs is already closed");
        if (docLengthsOutput == null)
        {
            docLengthsOutput = new PageChecksumsOutput(components.addOrGet(IndexComponentType.DOC_LENGTHS).openOutput(),
                                                       () -> components.tmpFileFor("doc_lengths_page_checksums"), maxInMemoryChecksums);
        }
        return docLengthsOutput;
    }

    public long termsLength()
    {
        return termsLength;
    }

    public long postingsLength()
    {
        return postingsLength;
    }

    public long positionsLength()
    {
        return positionsLength;
    }

    /**
     * Finishes {@code TERMS_DATA}, {@code POSTING_LISTS}, and optional {@code POSTING_POSITIONS} and {@code DOC_LENGTHS},
     * writes packed checksum pages {@code [termsData CRC32Cs][postingLists CRC32Cs][postingPositions CRC32Cs][docLengths CRC32Cs]}
     * into {@code PAGE_CHECKSUMS}, and removes any temporary spill files.
     */
    public void finish() throws IOException
    {
        if (finished)
            return;
        if (aborted)
            throw new IllegalStateException("V10IndexOutputs already aborted");
        finished = true;
        try
        {
            termsOutput.padToPageBoundary();
            postingsOutput.padToPageBoundary();
            termsOutput.finishData();
            postingsOutput.finishData();

            this.termsLength = termsOutput.position();
            this.postingsLength = postingsOutput.position();
            assert (termsLength & PageChecksums.PAGE_MASK) == 0L : "Unaligned terms length: " + termsLength;
            assert (postingsLength & PageChecksums.PAGE_MASK) == 0L : "Unaligned postings length: " + postingsLength;

            if (positionsOutput != null)
            {
                positionsOutput.padToPageBoundary();
                positionsOutput.finishData();
                this.positionsLength = positionsOutput.position();
                assert (positionsLength & PageChecksums.PAGE_MASK) == 0L : "Unaligned positions length: " + positionsLength;
            }
            else
            {
                this.positionsLength = 0L;
            }

            if (docLengthsOutput != null)
            {
                docLengthsOutput.close();
                this.docLengthsLength = docLengthsOutput.getFilePointer();
            }

            try (SequentialWriter checksumsSeq = components.addOrGet(IndexComponentType.PAGE_CHECKSUMS).openUnchecksummedOutput())
            {
                PageChecksums.Writer writer = new PageChecksums.Writer(checksumsSeq);
                termsOutput.copyChecksumsTo(writer);
                postingsOutput.copyChecksumsTo(writer);
                if (positionsOutput != null)
                    positionsOutput.copyChecksumsTo(writer);
                if (docLengthsOutput != null)
                    docLengthsOutput.copyChecksumsTo(writer);
                writer.finish();
            }
            if (docLengthsOutput != null)
                docLengthsOutput.discardChecksums();
            Throwable closeFail = Throwables.close(null, termsOutput, postingsOutput, positionsOutput);
            Throwables.maybeFail(closeFail, IOException.class);
        }
        catch (Throwable t)
        {
            abort();
            throw t;
        }
    }

    /**
     * Persists exact {@code TERMS_DATA}, {@code POSTING_LISTS}, {@code POSTING_POSITIONS}, and {@code DOC_LENGTHS} file
     * lengths into {@code META}.
     */
    public void writeMetadata(MetadataWriter writer) throws IOException
    {
        if (!finished || aborted)
            throw new IllegalStateException("finish() must succeed before writeMetadata()");
        try (IndexOutput out = writer.builder(PAGE_CHECKSUMS_META_NAME))
        {
            out.writeLong(termsLength);
            out.writeLong(postingsLength);
            out.writeLong(positionsLength);
            out.writeLong(docLengthsLength);
        }
    }

    public static FileLengths readFileLengths(MetadataSource source, String resourceDescription) throws IOException
    {
        IndexInput in;
        try
        {
            in = source.get(PAGE_CHECKSUMS_META_NAME);
        }
        catch (IllegalArgumentException e)
        {
            throw new CorruptIndexException("Missing " + PAGE_CHECKSUMS_META_NAME + " metadata entry", resourceDescription, e);
        }
        try (IndexInput input = in)
        {
            if (input.length() != 4L * Long.BYTES)
                throw new CorruptIndexException("Invalid " + PAGE_CHECKSUMS_META_NAME + " metadata length " + input.length(), resourceDescription);
            long termsLen = input.readLong();
            long postingsLen = input.readLong();
            long positionsLen = input.readLong();
            long docLengthsLen = input.readLong();
            if (termsLen < 0L || postingsLen < 0L || positionsLen < 0L || docLengthsLen < 0L)
            {
                throw new CorruptIndexException("Negative JA component lengths in META: terms=" + termsLen
                                                + ", postings=" + postingsLen + ", positions=" + positionsLen
                                                + ", docLengths=" + docLengthsLen,
                                                resourceDescription);
            }
            return new FileLengths(termsLen, postingsLen, positionsLen, docLengthsLen);
        }
    }

    public void abort()
    {
        if (aborted)
            return;
        aborted = true;
        termsOutput.abort();
        postingsOutput.abort();
        if (positionsOutput != null)
            positionsOutput.abort();
        if (docLengthsOutput != null)
            docLengthsOutput.discardChecksums();
    }

    @Override
    public void close()
    {
        if (!finished)
            abort();
    }
}
