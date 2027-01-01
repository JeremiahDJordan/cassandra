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

package org.apache.cassandra.index.json;

import java.util.concurrent.Future;

import org.apache.cassandra.cql3.BatchQueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A flush that waits for a write to the old memtable until it is closed. Other writes go to the new one.
 */
public class MemtableSwitch implements AutoCloseable
{
    private final ColumnFamilyStore table;
    private final OpOrder.Group write = Keyspace.writeOrder.start();
    private final Future<?> flush;
    private boolean isReleased;

    public MemtableSwitch(ColumnFamilyStore table)
    {
        this(table, 2);
    }

    /**
     * @param live how many memtables get writes then
     */
    public MemtableSwitch(ColumnFamilyStore table, int live)
    {
        this.table = table;
        this.flush = table.switchMemtable(ColumnFamilyStore.FlushReason.USER_FORCED);
        int found = table.getTracker().getView().liveMemtables.size();
        // each later flush would wait for the write
        if (found != live)
            releaseWrite();
        assertThat(found).isEqualTo(live);
    }

    /**
     * @param statement with the name of the table, for the old memtable
     */
    public void writeToOld(String statement)
    {
        ClientState state = ClientState.forInternalCalls();
        BatchStatement batch = (BatchStatement) QueryProcessor.parseStatement("BEGIN UNLOGGED BATCH " + statement + "; APPLY BATCH", state);
        long now = FBUtilities.nowInSeconds();
        for (IMutation mutation : batch.getMutations(state, BatchQueryOptions.DEFAULT, true, FBUtilities.timestampMicros(), now, Dispatcher.RequestTime.forImmediateExecution()))
        {
            for (PartitionUpdate update : mutation.getPartitionUpdates())
                table.apply(update, new CassandraWriteContext(write, null), true);
        }
    }

    /**
     * Lets the flush go on, without waiting for it.
     */
    public void releaseWrite()
    {
        if (!isReleased)
            write.close();
        isReleased = true;
    }

    @Override
    public void close()
    {
        releaseWrite();
        FBUtilities.waitOnFuture(flush);
    }
}
