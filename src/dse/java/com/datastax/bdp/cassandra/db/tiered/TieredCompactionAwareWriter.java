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

package com.datastax.bdp.cassandra.db.tiered;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReferenceArray;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

/**
 * Writes the output of a compaction of a table on TieredCompactionStrategy to the tiers, an sstable in each tier that
 * gets data. It only takes whole partitions, so the compaction can't use cursors.
 */
public class TieredCompactionAwareWriter extends CompactionAwareWriter
{
    private final TieredStorageStrategy strategy;
    private final Directories.DataDirectory[] locations;
    private final SSTableWriter[] writers;
    private final AtomicReferenceArray<File> openedDirectories;
    private final TieredRowWriter rowWriter;
    private final List<SSTableReader> preparedForCommit = new ArrayList<>();

    /**
     * @param locations the path each tier writes to, or null for those it chooses when it gets its first partition
     */
    public TieredCompactionAwareWriter(TieredStorageStrategy strategy,
                                       Directories.DataDirectory[] locations,
                                       CompactionRealm realm,
                                       Directories directories,
                                       ILifecycleTransaction txn,
                                       Set<SSTableReader> nonExpiredSSTables,
                                       boolean keepOriginals)
    {
        super(realm, directories, txn, nonExpiredSSTables, keepOriginals, false);
        this.strategy = strategy;
        this.locations = locations;
        this.writers = new SSTableWriter[strategy.getTiers().size()];
        this.openedDirectories = new AtomicReferenceArray<>(writers.length);
        this.rowWriter = new TieredRowWriter(strategy, this::writer);
    }

    private SSTableWriter writer(int tier)
    {
        if (writers[tier] == null)
        {
            TieredStorageStrategy.Tier output = strategy.getTier(tier);
            Directories.DataDirectory location = locations[tier] != null ? locations[tier] : output.getOutputLocation(txn.originals());
            // not file system errors, which would go to the disk failure policy
            if (location == null)
                throw new RuntimeException(String.format("No path of %s can take the output of %s", output, realm.metadata()));
            File directory = output.getDirectories().getLocationForDisk(location);
            if (output.getOutputSpace(location, txn.originals()) < getExpectedWriteSize())
                throw new RuntimeException(String.format("Not enough space for compactions to write %s to %s",
                                                         FBUtilities.prettyPrintMemory(getExpectedWriteSize()), directory));
            Descriptor descriptor = realm.newSSTableDescriptor(directory);
            writers[tier] = newWriterBuilder(descriptor).setKeyCount(estimatedTotalKeys)
                                                        .setMetadataCollector(new MetadataCollector(txn.originals(), realm.metadata().comparator))
                                                        .setSerializationHeader(SerializationHeader.make(realm.metadata(), nonExpiredSSTables))
                                                        .build(txn, realm);
            openedDirectories.set(tier, descriptor.directory);
            writers[tier].setMaxDataAge(maxAge);
        }
        return writers[tier];
    }

    /**
     * The directories of the sstables this writer writes.
     */
    public List<File> getOpenedDirectories()
    {
        List<File> directories = new ArrayList<>();
        for (int tier = 0; tier < openedDirectories.length(); tier++)
        {
            File directory = openedDirectories.get(tier);
            if (directory != null)
                directories.add(directory);
        }
        return directories;
    }

    private List<SSTableWriter> writers()
    {
        List<SSTableWriter> created = new ArrayList<>(writers.length);
        for (SSTableWriter writer : writers)
        {
            if (writer != null)
                created.add(writer);
        }
        return created;
    }

    @Override
    public AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        return rowWriter.append(partition);
    }

    @Override
    public boolean startPartition(DecoratedKey partitionKey, DeletionTime deletionTime)
    {
        throw new UnsupportedOperationException("TieredCompactionStrategy doesn't compact with cursors");
    }

    @Override
    public AbstractRowIndexEntry endPartition()
    {
        throw new UnsupportedOperationException("TieredCompactionStrategy doesn't compact with cursors");
    }

    @Override
    public void addUnfiltered(Unfiltered unfiltered)
    {
        throw new UnsupportedOperationException("TieredCompactionStrategy doesn't compact with cursors");
    }

    @Override
    protected boolean shouldSwitchWriterInCurrentLocation(DecoratedKey key)
    {
        return false;
    }

    @Override
    protected void doPrepare()
    {
        for (int tier = 0; tier < writers.length; tier++)
        {
            SSTableWriter writer = writers[tier];
            if (writer == null)
                continue;
            // a writer that only got a partition it refused, as its key was too long
            if (writer.getFilePointer() == 0)
            {
                writer.abort();
                txn.untrackNew(writer);
                writers[tier] = null;
                continue;
            }
            writer.onSSTableWriterSwitched();
            writer.prepareToCommit();
            writer.openResult(null);
            SSTableReader reader = writer.finished();
            try
            {
                txn.update(reader, false);
            }
            catch (Throwable t)
            {
                throw Throwables.throwAsUncheckedException(reader.selfRef().ensureReleased(t));
            }
            preparedForCommit.add(reader);
        }
        // the rewriter writes nothing: it checkpoints the transaction, obsoletes the originals and prepares it
        super.doPrepare();
    }

    @Override
    protected Throwable doCommit(Throwable accumulate)
    {
        for (SSTableWriter writer : writers())
            accumulate = writer.commit(accumulate);
        return super.doCommit(accumulate);
    }

    @Override
    protected Throwable doAbort(Throwable accumulate)
    {
        for (SSTableWriter writer : writers())
            accumulate = writer.abort(accumulate);
        return super.doAbort(accumulate);
    }

    @Override
    protected Throwable doPostCleanup(Throwable accumulate)
    {
        for (SSTableWriter writer : writers())
            accumulate = Throwables.close(accumulate, writer);
        return super.doPostCleanup(accumulate);
    }

    @Override
    public Collection<SSTableReader> finish()
    {
        super.finish();
        return preparedForCommit;
    }

    @Override
    public long bytesWritten()
    {
        long bytes = 0;
        for (SSTableWriter writer : writers())
            bytes += writer.getFilePointer();
        return bytes;
    }

    @Override
    public String getCurrentFileName()
    {
        List<SSTableWriter> created = writers();
        return created.isEmpty() ? null : created.get(created.size() - 1).getFilename();
    }
}
