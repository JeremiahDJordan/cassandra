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

package org.apache.cassandra.test.microbench;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.TearDown;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_TRIE_COMPACTION;

/**
 * Compacts the sstables of {@link BaseCompactionBench}, reading and writing files, on one thread. Run it with
 * {@code -p sstableFormat=bti,trie}.
 */
public class CompactionPipelineBench extends BaseCompactionBench
{
    /** Compacts with the iterators rather than with the cursors or the trie merger. */
    @Param("false")
    boolean iterators;

    private Set<Descriptor> inputs;

    @Setup(Level.Iteration)
    public void setupPipeline()
    {
        ALLOW_CURSOR_COMPACTION.setBoolean(!iterators);
        ALLOW_TRIE_COMPACTION.setBoolean(!iterators);
    }

    @Benchmark
    public void compact()
    {
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        inputs = new HashSet<>();
        for (SSTableReader sstable : sstables)
            inputs.add(sstable.descriptor);
        LifecycleTransaction txn = cfs.getTracker().tryModify(sstables, OperationType.COMPACTION);
        new CompactionTask(cfs, txn, CompactionManager.NO_GC, true, null).execute();
    }

    @TearDown(Level.Invocation)
    public void restoreInputs()
    {
        Set<SSTableReader> live = new HashSet<>(cfs.getLiveSSTables());
        cfs.getTracker().removeUnsafe(live);
        List<SSTableReader> reopened = new ArrayList<>();
        for (SSTableReader sstable : live)
        {
            sstable.selfRef().release();
            if (inputs.contains(sstable.descriptor))
                continue;
            for (Component component : sstable.descriptor.discoverComponents())
                sstable.descriptor.fileFor(component).delete();
        }
        for (Descriptor input : inputs)
            reopened.add(SSTableReader.open(cfs, input));
        cfs.getTracker().addInitialSSTables(reopened);
    }
}
