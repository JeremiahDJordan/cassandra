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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.db.SystemKeyspace.BATCHES;
import static org.apache.cassandra.db.SystemKeyspace.PAXOS;

/**
 * The data of a node that Apache Cassandra 4.0 can't read, which keeps the node from going back to it: sstables it
 * can't read or without sequence identifiers, and hints, batches and Paxos state of DataStax versions, as a node that
 * ran in storage_compatibility_mode UPGRADING has. Commit log segments of DataStax versions don't count, as they are
 * replayed before the node runs in storage_compatibility_mode CASSANDRA_4.
 */
public final class RollbackEligibility
{
    private static final Logger logger = LoggerFactory.getLogger(RollbackEligibility.class);

    private RollbackEligibility()
    {
    }

    /**
     * Warns, on a node in storage_compatibility_mode CASSANDRA_4, of the data that keeps it from going back to Apache
     * Cassandra 4.0.
     */
    public static void warnInCassandra4Mode()
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() != StorageCompatibilityMode.CASSANDRA_4)
            return;

        List<String> blockers = blockers();
        if (!blockers.isEmpty())
            logger.warn("This node holds data Apache Cassandra 4.0 can't read, so it can't go back to Apache Cassandra 4.0 " +
                        "while the data exists: {}", String.join("; ", blockers));
    }

    @VisibleForTesting
    static List<String> blockers()
    {
        List<String> blockers = new ArrayList<>();

        Set<String> tables = new TreeSet<>();
        for (Keyspace keyspace : Keyspace.all())
        {
            for (ColumnFamilyStore table : keyspace.getColumnFamilyStores())
            {
                for (ColumnFamilyStore cfs : table.concatWithIndexes())
                {
                    for (SSTableReader sstable : cfs.getLiveSSTables())
                    {
                        if (!(sstable.descriptor.id instanceof SequenceBasedSSTableId) || !ApacheReadability.unreadable(sstable).isEmpty())
                            tables.add(cfs.getKeyspaceName() + '.' + cfs.name);
                    }
                }
            }
        }
        if (!tables.isEmpty())
            blockers.add(String.format("sstables without integer generations or in formats Apache Cassandra 4.0 doesn't read on %s; " +
                                       "rewrite them with nodetool upgradesstables -a",
                                       String.join(", ", tables)));

        if (HintsService.hasDataStaxVersionFiles(DatabaseDescriptor.getHintsDirectory()))
            blockers.add("hints of DataStax versions; let them be delivered");
        if (hasDataStaxVersion(BATCHES, "version"))
            blockers.add("batches of DataStax versions; let them replay, or run nodetool replaybatchlog");
        if (hasDataStaxVersionPaxos("most_recent_commit") || hasDataStaxVersionPaxos("proposal"))
            blockers.add("Paxos state of DataStax versions; it is replaced by the next Paxos round on its partition, " +
                         "or expires after the table's gc_grace_seconds, at least 3 hours");

        return blockers;
    }

    /**
     * Whether a live Paxos commit or proposal, {@code column}, is of a DataStax version. A commit clears its proposal and
     * leaves the proposal's version. One row at a time, as the values can be large.
     */
    private static boolean hasDataStaxVersionPaxos(String column)
    {
        String query = String.format("SELECT writetime(%1$s) AS written FROM %2$s.%3$s WHERE %1$s_version > %4$d ALLOW FILTERING",
                                     column, SchemaConstants.SYSTEM_KEYSPACE_NAME, PAXOS, MessagingService.VERSION_40);
        for (UntypedResultSet.Row row : QueryProcessor.executeInternalWithPaging(query, PageSize.inRows(1)))
        {
            if (row.has("written"))
                return true;
        }
        return false;
    }

    private static boolean hasDataStaxVersion(String table, String column)
    {
        String query = String.format("SELECT %s FROM %s.%s WHERE %s > %d LIMIT 1 ALLOW FILTERING",
                                     column, SchemaConstants.SYSTEM_KEYSPACE_NAME, table, column, MessagingService.VERSION_40);
        return !QueryProcessor.executeInternal(query).isEmpty();
    }
}
