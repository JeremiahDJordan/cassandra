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

package org.apache.cassandra.io.sstable.format.big;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.indexsummary.IndexSummary;
import org.apache.cassandra.io.util.DataOutputStreamPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

public class IndexSummaryComponent
{
    private static final Logger logger = LoggerFactory.getLogger(IndexSummaryComponent.class);

    public final IndexSummary indexSummary;
    public final DecoratedKey first;
    public final DecoratedKey last;

    public IndexSummaryComponent(IndexSummary indexSummary, DecoratedKey first, DecoratedKey last)
    {
        this.indexSummary = indexSummary;
        this.first = first;
        this.last = last;
    }

    public static Pair<DecoratedKey, DecoratedKey> loadFirstAndLastKey(File summaryFile, IPartitioner partitioner) throws IOException
    {
        if (!summaryFile.exists())
        {
            if (logger.isDebugEnabled())
                logger.debug("Index summary {} does not exist", summaryFile.absolutePath());
            return null;
        }

        try (FileInputStreamPlus iStream = summaryFile.newInputStream())
        {
            return new IndexSummary.IndexSummarySerializer().deserializeFirstLastKey(iStream, partitioner);
        }
    }

    /**
     * Load index summary, first key and last key from Summary.db file if it exists.
     * <p>
     * Throws an {@link IOException} if loaded index summary has different index interval from current value stored in
     * schema, or if the file is corrupted; the summary then needs to be rebuilt.
     */
    public static IndexSummaryComponent load(File summaryFile, TableMetadata metadata) throws IOException
    {
        return load(summaryFile, metadata, metadata.params.minIndexInterval, metadata.params.maxIndexInterval);
    }

    /**
     * Load index summary, first key and last key from Summary.db file if it exists, checking the index intervals of
     * the summary against the given ones instead of those of the table.
     */
    public static IndexSummaryComponent load(File summaryFile, TableMetadata metadata, int minIndexInterval, int maxIndexInterval) throws IOException
    {
        if (!summaryFile.exists())
        {
            if (logger.isDebugEnabled())
                logger.debug("Index summary {} does not exist", summaryFile.absolutePath());
            return null;
        }

        IndexSummary summary = null;
        try (FileInputStreamPlus iStream = summaryFile.newInputStream())
        {
            long length = summaryFile.length();
            summary = IndexSummary.serializer.deserialize(iStream,
                                                          metadata.partitioner,
                                                          minIndexInterval,
                                                          maxIndexInterval,
                                                          length);
            DecoratedKey first = metadata.partitioner.decorateKey(readKey(iStream));
            DecoratedKey last = metadata.partitioner.decorateKey(readKey(iStream));
            if (iStream.read() != -1)
                throw new IOException("Unexpected bytes after the last key");

            // the first entry is the first partition
            if (summary.size() > 0 && !ByteBuffer.wrap(summary.getKey(0)).equals(first.getKey()))
                throw new IOException("The first entry does not match the first key");
            try
            {
                if (summary.size() > 0 && last.compareTo(metadata.partitioner.decorateKey(ByteBuffer.wrap(summary.getKey(summary.size() - 1)))) < 0)
                    throw new IOException("The last key is before the last entry");
            }
            catch (RuntimeException | AssertionError e)
            {
                throw new IOException("Unreadable last key", e);
            }

            return new IndexSummaryComponent(summary, first, last);
        }
        catch (IOException ex)
        {
            if (summary != null)
                summary.close();

            throw new IOException(String.format("Cannot deserialize index summary from %s", summaryFile), ex);
        }
    }

    private static ByteBuffer readKey(FileInputStreamPlus in) throws IOException
    {
        int length = in.readInt();
        if (length < 0 || length > FBUtilities.MAX_UNSIGNED_SHORT)
            throw new IOException("Invalid key length " + length);
        return ByteBufferUtil.read(in, length);
    }

    /**
     * Checks the first and last keys against the ones of the sstable statistics, and the index position of the last
     * entry against the length of the primary index.
     *
     * @param first the first key of the sstable, or null if it is not known
     * @param last the last key of the sstable, or null if it is not known
     * @param indexLength the length of the primary index
     */
    public void validate(DecoratedKey first, DecoratedKey last, long indexLength) throws IOException
    {
        if (first != null && !first.equals(this.first) || last != null && !last.equals(this.last))
            throw new IOException("The first and last keys do not match the ones of the sstable");

        int size = indexSummary.size();
        if (size > 0 && indexSummary.getPosition(size - 1) >= indexLength)
            throw new IOException(String.format("The last entry is at index position %d of %d", indexSummary.getPosition(size - 1), indexLength));
    }

    /**
     * Save index summary to Summary.db file.
     */
    public void save(File summaryFile, boolean deleteOnFailure) throws IOException
    {
        if (summaryFile.exists())
            summaryFile.delete();

        try (DataOutputStreamPlus oStream = summaryFile.newOutputStream(File.WriteMode.OVERWRITE))
        {
            IndexSummary.serializer.serialize(indexSummary, oStream);
            ByteBufferUtil.writeWithLength(first.getKey(), oStream);
            ByteBufferUtil.writeWithLength(last.getKey(), oStream);
        }
        catch (IOException ex)
        {
            if (deleteOnFailure)
                summaryFile.deleteIfExists();
            throw new IOException("Failed to save index summary to " + summaryFile, ex);
        }
    }
}
