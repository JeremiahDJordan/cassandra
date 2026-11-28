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
package org.apache.cassandra.service;

import java.util.Collections;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.UUIDGen;

import static org.assertj.core.api.Assertions.assertThat;

public class RollbackEligibilityTest extends CQLTester
{
    // test-bigtable sets sequence identifiers; clear it so the identifiers follow the compatibility mode
    @BeforeClass
    public static void setUpSSTableIdentifiers()
    {
        DatabaseDescriptor.getRawConfig().enable_uuid_sstable_identifiers = null;
    }

    @Test
    public void testBlockers() throws Throwable
    {
        // the mode writes big sstables with sequence identifiers
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
            execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
            flush();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
        String apacheReadable = currentTable();
        assertThat(RollbackEligibility.blockers()).noneMatch(blocker -> blocker.contains(KEYSPACE + '.' + apacheReadable));

        // a legacy index created outside the mode, on a table whose own sstables Apache reads
        createIndex("CREATE INDEX v_idx ON %s(v)");
        flush();
        assertThat(RollbackEligibility.blockers()).anyMatch(blocker -> blocker.contains(KEYSPACE + '.' + apacheReadable + ".v_idx")
                                                                       && !blocker.contains(KEYSPACE + '.' + apacheReadable + ',')
                                                                       && !blocker.contains(KEYSPACE + '.' + apacheReadable + ';'));

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES (0, 0)");
        flush();
        assertThat(RollbackEligibility.blockers()).anyMatch(blocker -> blocker.startsWith("sstables without integer generations or in formats Apache Cassandra 4.0 doesn't read on ")
                                                                       && blocker.contains(KEYSPACE + '.' + currentTable())
                                                                       && blocker.endsWith("; rewrite them with nodetool upgradesstables -a"));

        // a commit clears its proposal and leaves the proposal's version
        String paxos = "Paxos state of DataStax versions; it is replaced by the next Paxos round on its partition, " +
                       "or expires after the table's gc_grace_seconds, at least 3 hours";
        QueryProcessor.executeInternal("UPDATE system.paxos SET proposal_version = ? WHERE row_key = ? AND cf_id = ?",
                                       MessagingService.VERSION_DS_12, ByteBufferUtil.bytes(0), getCurrentColumnFamilyStore().metadata.id.asUUID());
        assertThat(RollbackEligibility.blockers()).doesNotContain(paxos);

        Mutation mutation = new RowUpdateBuilder(getCurrentColumnFamilyStore().metadata(), FBUtilities.timestampMicros(), 2).add("v", 2).build();
        SystemKeyspace.savePaxosProposal(Commit.newProposal(UUIDGen.getTimeUUID(), mutation.getPartitionUpdate(getCurrentColumnFamilyStore().metadata())));
        assertThat(RollbackEligibility.blockers()).contains(paxos);

        BatchlogManager.store(Batch.createLocal(UUIDGen.getTimeUUID(), FBUtilities.timestampMicros(), Collections.singleton(mutation)));
        assertThat(RollbackEligibility.blockers()).contains("batches of DataStax versions; let them replay, or run nodetool replaybatchlog");

        UUID hostId = UUID.randomUUID();
        HintsService.instance.write(hostId, Hint.create(mutation, System.currentTimeMillis()));
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));
        assertThat(RollbackEligibility.blockers()).hasSize(4).contains("hints of DataStax versions; let them be delivered");
    }
}
