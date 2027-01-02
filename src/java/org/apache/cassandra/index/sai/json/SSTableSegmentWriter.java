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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.json.DocumentSource;
import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.json.DeletionsWriter;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.index.sai.disk.json.RowKeysWriter;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Follows the writer of an sstable to make its segment. The rows of the segment are those with a document or a deletion of one. Each
 * document is looked for in the segments that the documents come from, and only parsed when none of them has it.
 */
final class SSTableSegmentWriter implements SSTableFlushObserver
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableSegmentWriter.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** Of an sstable, as the segments have an int for the number of a row. */
    @VisibleForTesting
    static volatile int maxRows = Integer.MAX_VALUE;

    private final Descriptor descriptor;
    private final DocumentSource documents;
    private final SegmentFiles files;
    private final OperationSegments operation;
    private final Consumer<SSTableSegmentWriter> onEnd;
    private final Runnable onAbort;
    private final Runnable onRefused;

    private final RowKeysWriter rowKeys;
    private final DeletionsWriter deletions;
    private final ClusteringComparator comparator;
    /** For each source the rows from the current token on, or {@code null} after the last one. */
    private final KeyedRows[] sources;
    private final RowNumbers[] numbers;
    private final ParsedDocuments parsed;
    /** Whether this is a build for an sstable that exists, which fails if it can't have a segment. A flush or a compaction goes on without one. */
    private final boolean isBuild;

    @Nullable
    private DecoratedKey key;
    @Nullable
    private MemtableDocuments.Shard shard;
    /** Whether the row keys have the current partition. */
    private boolean isPartitionStarted;
    /** Whether the deletions of ranges have it. */
    private boolean hasRanges;
    /** The write time of the deletion of the current partition. Without clustering columns also that of its row or document, if that is newer. */
    private long deletion = RowKeysReader.NO_DELETION;
    private DeletionTime partitionDeletion = DeletionTime.LIVE;
    private long firstToken = Long.MIN_VALUE;
    private volatile boolean hasAllRows;
    private boolean isOver;
    private boolean isGivenUp;
    /**
     * @param onEnd called once, when the segment is written or given up
     * @param onAbort called when the sstable is given up, which can be after its segment was written
     * @param onRefused called when the sstable has a row that a segment can't have
     */
    SSTableSegmentWriter(Descriptor descriptor, DocumentSource documents, ClusteringComparator comparator, SegmentFiles files, OperationSegments operation,
                         boolean isBuild, Consumer<SSTableSegmentWriter> onEnd, Runnable onAbort, Runnable onRefused)
    throws IOException
    {
        this.descriptor = descriptor;
        this.documents = documents;
        this.comparator = comparator;
        this.files = files;
        this.operation = operation;
        this.isBuild = isBuild;
        this.onEnd = onEnd;
        this.onAbort = onAbort;
        this.onRefused = onRefused;
        long maxBytes = 1024L * 1024L * DatabaseDescriptor.getSAISegmentWriteBufferSpace() / DatabaseDescriptor.getConcurrentCompactors();
        this.parsed = new ParsedDocuments(files::ofPart, maxBytes, files.patternPaths(), files.textPaths(), this::logLongWord);
        this.sources = new KeyedRows[operation.sources().size()];
        this.numbers = new RowNumbers[sources.length];
        this.rowKeys = new RowKeysWriter(files, comparator.size() > 0);
        this.deletions = new DeletionsWriter(files);
        operation.add(this);
    }

    @Override
    public void begin()
    {
    }

    @Override
    public void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI)
    {
        finishPartition();
        partitionDeletion = DeletionTime.LIVE;
        this.key = key;
        if (operation.memtable != null)
            shard = operation.memtable.shard(key);
    }

    @Override
    public void partitionLevelDeletion(DeletionTime deletionTime)
    {
        partitionDeletion = deletionTime;
        deletion = Math.max(deletion, deletionTime.markedForDeleteAt());
    }

    @Override
    public void staticRow(Row staticRow)
    {
    }

    @Override
    public void nextUnfilteredCluster(Unfiltered unfiltered)
    {
        if (isGivenUp)
            return;
        if (!unfiltered.isRow())
        {
            add((RangeTombstoneMarker) unfiltered);
            return;
        }
        Row row = (Row) unfiltered;
        // with clustering columns the deletion of the partition isn't a part of the row
        RowDocument document = documents.documentOf(key, row, comparator.size() == 0 ? partitionDeletion : DeletionTime.LIVE);
        boolean hasDocument = document != null && !document.isDeletion();
        long deletionOfRow = row.deletion().time().markedForDeleteAt();
        if (document != null && !hasDocument)
            deletionOfRow = Math.max(deletionOfRow, document.timestamp());
        try
        {
            if (hasDocument)
                add(row.clustering(), document, document.timestamp(), document.oldestTimestamp());
            else if (comparator.size() == 0)
                deletion = Math.max(deletion, deletionOfRow);
            else if (deletionOfRow != RowKeysReader.NO_DELETION)
                add(row.clustering(), null, deletionOfRow, deletionOfRow);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, descriptor.baseFile());
        }
    }

    /**
     * Adds the deletion of the last partition. Without clustering columns its row has it, if there is one.
     */
    void finishPartition()
    {
        if (deletion != RowKeysReader.NO_DELETION && !isGivenUp)
        {
            try
            {
                if (comparator.size() == 0)
                {
                    if (!isPartitionStarted)
                        add(Clustering.EMPTY, null, deletion, deletion);
                }
                else
                {
                    if (!isPartitionStarted)
                        startPartition();
                    deletions.addPartition(deletion);
                }
            }
            catch (IOException e)
            {
                throw new FSWriteError(e, descriptor.baseFile());
            }
        }
        isPartitionStarted = false;
        hasRanges = false;
        deletion = RowKeysReader.NO_DELETION;
    }

    private void startPartition() throws IOException
    {
        long token = key.getToken().getLongValue();
        if (firstToken == Long.MIN_VALUE)
            firstToken = token;
        rowKeys.startPartition(token, key.getKey(), comparator.size() == 0 ? RowKeysReader.NO_DELETION : deletion);
        isPartitionStarted = true;
    }

    private void add(RangeTombstoneMarker marker)
    {
        try
        {
            if (!canHave(marker.clustering(), deletions.bounds(), "bounds of deleted ranges"))
                return;
            if (!isPartitionStarted)
                startPartition();
            if (!hasRanges)
                deletions.startPartition(key.getToken().getLongValue(), key.getKey());
            hasRanges = true;
            rowKeys.coverPartition();
            deletions.add(ByteBuffer.wrap(RowKey.bytesOf(marker.clustering(), comparator)),
                          marker.isClose(false) ? marker.closeDeletionTime(false).markedForDeleteAt() : RowKeysReader.NO_DELETION,
                          marker.isOpen(false) ? marker.openDeletionTime(false).markedForDeleteAt() : RowKeysReader.NO_DELETION);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, descriptor.baseFile());
        }
    }

    /**
     * @param place of a row or a bound
     * @param count how many of these there are
     * @return whether the segment can have it, else the sstable gets none
     */
    private boolean canHave(ClusteringPrefix<?> place, int count, String kind)
    {
        if (TypeUtil.hasEmptyFieldEncodedAsNull(comparator, place))
        {
            // searches would read another row in place of this one, and the two bounds of a range can be the same
            refuse(String.format(StorageAttachedIndex.EMPTY_CLUSTERING_FIELD_ROW_ERROR, key + ", " + place.clusteringString(comparator.subtypes())));
            return false;
        }
        if (count >= maxRows)
        {
            refuse("It has more than " + maxRows + ' ' + kind + ", which is the most that a segment can number");
            return false;
        }
        return true;
    }

    /**
     * @return the number of the next row, or -1 if the segment can't have it
     */
    private int startRow(Clustering<?> clustering) throws IOException
    {
        if (!canHave(clustering, rowKeys.rows(), "rows"))
            return -1;
        if (!isPartitionStarted)
            startPartition();
        return rowKeys.rows();
    }

    /**
     * @param document {@code null} for a deletion
     */
    private void add(Clustering<?> clustering, @Nullable RowDocument document, long timestamp, long oldestTimestamp) throws IOException
    {
        int row = startRow(clustering);
        if (row < 0)
            return;
        if (row == 0 && shard == null)
            start(key.getToken().getLongValue());
        ByteBuffer clusteringBytes = comparator.size() == 0 ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBuffer.wrap(RowKey.bytesOf(clustering, comparator));
        long hash = document == null ? KeyedRows.DELETION : SegmentSource.hash(document);
        if (document != null && !findInSources(clusteringBytes, timestamp, hash, row))
            parsed.add(document, row);
        rowKeys.add(clusteringBytes, timestamp, oldestTimestamp, hash);
    }

    private void logLongWord()
    {
        noSpamLogger.warn("A word of a document in {} is over the max term size, so the JSON index {} leaves it out", descriptor,
                          files.indexComponents().componentsContext().getIndexName());
    }

    /**
     * To be called for a row that a segment can't have, so that the sstable gets none.
     */
    private void refuse(String reason)
    {
        String message = descriptor + " can't have a segment of the JSON index on " + documents.name() + ". " + reason;
        onRefused.run();
        if (isBuild)
            throw new IllegalArgumentException(message);
        logger.error(message);
        operation.remove(this);
        giveUp();
        isGivenUp = true;
    }

    private void start(long token)
    {
        List<SegmentSource> all = operation.sources();
        for (int i = 0; i < sources.length; i++)
        {
            try
            {
                sources[i] = all.get(i).rows();
                if (sources[i] != null && !sources[i].seek(token))
                    closeSource(i);
            }
            catch (IOException | RuntimeException e)
            {
                leaveOut(i, e);
            }
        }
    }

    private boolean findInSources(ByteBuffer clustering, long timestamp, long hash, int row)
    {
        if (shard != null)
        {
            int found = shard.find(key, clustering, timestamp, hash);
            if (found < 0)
                return false;
            map(shard.position, found, row);
            return true;
        }

        long token = key.getToken().getLongValue();
        boolean isFound = false;
        for (int i = 0; i < sources.length && !isFound; i++)
        {
            int order = -1;
            while (sources[i] != null && !isFound && (order = sources[i].compareTo(token, key.getKey(), clustering)) <= 0)
            {
                isFound = order == 0 && sources[i].timestamp() == timestamp && sources[i].hash() == hash;
                if (isFound)
                    map(i, sources[i].row(), row);
                advance(i);
            }
        }
        return isFound;
    }

    private void map(int source, int input, int output)
    {
        if (numbers[source] == null)
            numbers[source] = operation.sources().get(source).numbers();
        numbers[source].set(input, output);
    }

    private void advance(int source)
    {
        try
        {
            if (!sources[source].advance())
                closeSource(source);
        }
        catch (IOException | RuntimeException e)
        {
            leaveOut(source, e);
        }
    }

    /**
     * What was found in the source is right, as all of a row was compared. The documents of its other rows are parsed.
     */
    private void leaveOut(int source, Exception e)
    {
        logger.error("The rows of a JSON segment can't be read to the end, the others of its documents are parsed for {}", descriptor, e);
        closeSource(source);
    }

    private void closeSource(int source)
    {
        FileUtils.closeQuietly(sources[source]);
        sources[source] = null;
    }

    @Override
    public void onSSTableWriterSwitched()
    {
        finishPartition();
        hasAllRows = true;
    }

    @Override
    public void complete(SSTable sstable)
    {
        if (isOver)
            return;
        try
        {
            operation.write(this);
            // the TOC lists them already
            if (!files.isComplete())
                sstable.unregisterComponents(IndexDescriptor.perIndexComponentsForBuild(files.indexComponents().componentsContext(), files.indexComponents().buildId()), null);
            if (parsed.count() > 0)
                logger.debug("Parsed {} of the {} documents of {} for {}", parsed.count(), rowCount(), descriptor, documents.name());
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, descriptor.baseFile());
        }
        end();
    }

    @Override
    public void abort(Throwable accumulator)
    {
        onAbort.run();
        if (isOver)
            return;
        operation.remove(this);
        giveUp();
        end();
    }

    /**
     * Removes what there is of the segment.
     */
    void giveUp()
    {
        parsed.close();
        FileUtils.closeQuietly(rowKeys, deletions);
        files.delete();
    }

    private void end()
    {
        isOver = true;
        for (int i = 0; i < sources.length; i++)
            closeSource(i);
        onEnd.accept(this);
    }

    /**
     * Writes the keys of the rows to the end, before the segment is complete.
     */
    void finishRowKeys() throws IOException
    {
        rowKeys.finish();
        rowKeys.close();
        deletions.finish();
        deletions.close();
    }

    Descriptor descriptor()
    {
        return descriptor;
    }

    SegmentFiles files()
    {
        return files;
    }

    ParsedDocuments parsed()
    {
        return parsed;
    }

    /**
     * @return for the rows of a source those of the sstable
     */
    RowNumbers numbers(int source)
    {
        return numbers[source] != null ? numbers[source] : new RowNumbers();
    }

    int rowCount()
    {
        return rowKeys.rows();
    }

    long firstToken()
    {
        return firstToken;
    }

    boolean hasAllRows()
    {
        return hasAllRows;
    }
}
