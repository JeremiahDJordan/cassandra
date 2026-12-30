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

package org.apache.cassandra.db.compaction.differential;

import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config.CorruptedTombstoneStrategy;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.differential.TrieCompactionComparison.Pipeline;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.db.compaction.CursorReadRecords.complexRecord;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.complex;
import static org.apache.cassandra.db.compaction.differential.DirectSSTableWriter.elementTombstone;
import static org.junit.Assert.assertEquals;

/**
 * The scenarios of {@link InvalidDeletionDifferentialCompactionTest} with trie sstables, whose compactions check what the
 * iterators check of BTI ones, and also the static rows and the partition deletions.
 */
public class TrieInvalidDeletionDifferentialCompactionTest extends InvalidDeletionDifferentialCompactionTest
{
    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return Collections.singletonList(new Object[]{ "bti" });
    }

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    @Override
    void assertWarningsAndRejection(String cql, SSTableSetup setup, String iteratorException, String cursorException,
                                    int iteratorWarnings, int cursorWarnings) throws Exception
    {
        assertPipelines(cql, setup, iteratorException, iteratorException, iteratorWarnings > 0, iteratorWarnings > 0);
    }

    @Override
    void assertUncheckedByIterator(String cql, SSTableSetup setup, String cursorException, int cursorWarnings) throws Throwable
    {
        assertPathsDiffer(cql, setup, COMPLETED, REJECTED);
    }

    private void assertPathsDiffer(String cql, SSTableSetup setup, String btiException, String trieException) throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.disabled, cql, setup);
        assertOutputsMatch(CorruptedTombstoneStrategy.warn, cql, setup);
        assertPipelines(cql, setup, btiException, trieException, !btiException.equals(COMPLETED), !trieException.equals(COMPLETED));
    }

    private void assertPipelines(String cql, SSTableSetup setup, String btiException, String trieException, boolean btiWarns, boolean trieWarns) throws Exception
    {
        for (Pipeline pipeline : Pipeline.values())
        {
            boolean isBti = pipeline == Pipeline.BTI_ITERATOR;
            Outcome warn = compactOnce(cql, setup, CorruptedTombstoneStrategy.warn, pipeline);
            assertEquals(pipeline.toString(), COMPLETED, warn.result);
            assertEquals("whether " + pipeline + " warns", isBti ? btiWarns : trieWarns, warn.warnings > 0);
            assertEquals(pipeline.toString(), isBti ? btiException : trieException,
                         compactOnce(cql, setup, CorruptedTombstoneStrategy.exception, pipeline).result);
        }
    }

    @Override
    void assertBothPathsCorrupt(String cql, SSTableSetup setup) throws Exception
    {
        for (CorruptedTombstoneStrategy strategy : CorruptedTombstoneStrategy.values())
            for (Pipeline pipeline : Pipeline.values())
                assertEquals(strategy + " " + pipeline, CORRUPT, compactOnce(cql, setup, strategy, pipeline).result);
    }

    private Outcome compactOnce(String cql, SSTableSetup setup, CorruptedTombstoneStrategy strategy, Pipeline pipeline) throws Exception
    {
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(pipeline.format());
        try (WithProperties properties = pipeline.select())
        {
            return compactOnce(cql, setup, strategy, false, task -> task.execute());
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
        }
    }

    /** The merger checks the liveness of rows, and the iterators don't. */
    @Test
    @Override
    public void rowLivenessWithInvalidExpirationTime() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.disabled, REGULAR_TABLE, this::writeInvalidExpirationTime);
        assertOutputsMatch(CorruptedTombstoneStrategy.warn, REGULAR_TABLE, this::writeInvalidExpirationTime);
        for (Pipeline pipeline : Pipeline.values())
            assertEquals(pipeline.toString(), pipeline == Pipeline.TRIE_MERGER ? REJECTED : COMPLETED,
                         compactOnce(REGULAR_TABLE, this::writeInvalidExpirationTime, CorruptedTombstoneStrategy.exception, pipeline).result);
    }

    /** The complex deletion is read as {@link DeletionTime#LIVE}, and there are no cells. */
    @Test
    public void complexDeletionAtMinTimestampWithNoCells() throws Throwable
    {
        assertOutputsMatch(CorruptedTombstoneStrategy.exception, REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0,
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, LivenessInfo.create(TS, 0), DeletionTime.LIVE, complex(m, minTimestampDeletion())))
                .write();
            return List.of(rowRecord(1, TS), complexRecord(m, DeletionTime.LIVE, 0));
        });
    }

    /** An element at the timestamp of its complex deletion is kept in a BTI sstable and dropped from a trie one. */
    @Test
    public void invalidElementTombstoneAtComplexDeletion() throws Throwable
    {
        assertPathsDiffer(REGULAR_TABLE, cfs -> {
            ColumnMetadata m = column(cfs, "m");
            new DirectSSTableWriter(cfs)
                .partition(0,
                           liveRow(cfs, 0),
                           DirectSSTableWriter.row(1, LivenessInfo.create(TS, 0), DeletionTime.LIVE,
                                                   complex(m, DeletionTime.build(TS, minTimestampDeletion().localDeletionTime()), elementTombstone(m, TS, Cell.INVALID_DELETION_TIME, 1))))
                .write();
            return List.of();
        }, REJECTED, COMPLETED);
    }
}
