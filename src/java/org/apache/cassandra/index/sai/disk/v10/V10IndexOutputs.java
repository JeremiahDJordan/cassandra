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
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.index.CorruptIndexException;

/**
 * Long-lived format JA output session holding one sequential writer for {@code TERMS_DATA} and one for
 * {@code POSTING_LISTS} across all segments of an index build, streaming per-page {@link java.util.zip.CRC32C}
 * checksums into {@link IndexComponentType#PAGE_CHECKSUMS} on {@link #finish()}.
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

        public FileLengths(long termsLength, long postingsLength)
        {
            this.termsLength = termsLength;
            this.postingsLength = postingsLength;
        }
    }

    private final IndexComponents.ForWrite components;
    private final PageChecksums.Output termsOutput;
    private final PageChecksums.Output postingsOutput;

    private long termsLength;
    private long postingsLength;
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

    public long termsLength()
    {
        return termsLength;
    }

    public long postingsLength()
    {
        return postingsLength;
    }

    /**
     * Finishes {@code TERMS_DATA} and {@code POSTING_LISTS}, writes packed checksum pages
     * {@code [termsData CRC32Cs][postingLists CRC32Cs]} into {@code PAGE_CHECKSUMS}, and removes
     * any temporary spill files.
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

            try (SequentialWriter checksumsSeq = components.addOrGet(IndexComponentType.PAGE_CHECKSUMS).openUnchecksummedOutput())
            {
                PageChecksums.Writer writer = new PageChecksums.Writer(checksumsSeq);
                termsOutput.copyChecksumsTo(writer);
                postingsOutput.copyChecksumsTo(writer);
                writer.finish();
            }
            Throwable closeFail = Throwables.close(null, termsOutput, postingsOutput);
            Throwables.maybeFail(closeFail, IOException.class);
        }
        catch (Throwable t)
        {
            abort();
            throw t;
        }
    }

    /**
     * Persists exact {@code TERMS_DATA} and {@code POSTING_LISTS} file lengths into {@code META}.
     */
    public void writeMetadata(MetadataWriter writer) throws IOException
    {
        if (!finished || aborted)
            throw new IllegalStateException("finish() must succeed before writeMetadata()");
        try (IndexOutput out = writer.builder(PAGE_CHECKSUMS_META_NAME))
        {
            out.writeLong(termsLength);
            out.writeLong(postingsLength);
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
            if (input.length() != 2L * Long.BYTES)
                throw new CorruptIndexException("Invalid " + PAGE_CHECKSUMS_META_NAME + " metadata length " + input.length(), resourceDescription);
            long termsLen = input.readLong();
            long postingsLen = input.readLong();
            if (termsLen < 0L || postingsLen < 0L)
                throw new CorruptIndexException("Negative JA component lengths in META: terms=" + termsLen + ", postings=" + postingsLen, resourceDescription);
            return new FileLengths(termsLen, postingsLen);
        }
    }

    public void abort()
    {
        if (aborted)
            return;
        aborted = true;
        termsOutput.abort();
        postingsOutput.abort();
    }

    @Override
    public void close()
    {
        if (!finished)
            abort();
    }
}
