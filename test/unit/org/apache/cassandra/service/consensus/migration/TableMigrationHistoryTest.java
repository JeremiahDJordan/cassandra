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
package org.apache.cassandra.service.consensus.migration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.NormalizedRanges;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.transformations.MaybeFinishConsensusMigrationForTableAndRange;

import static org.apache.cassandra.dht.NormalizedRanges.normalizedRanges;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TableMigrationHistoryTest extends CQLTester
{
    private final TableMigrationHistory history = new TableMigrationHistory();
    private final List<ClusterMetadata> epochs = new ArrayList<>();

    // a migration needs it
    @Before
    public void setPaxosV2()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
    }

    @Test
    public void testReversedTwice()
    {
        ClusterMetadata full = create("full");
        ClusterMetadata off = alter("transactional_mode = 'off'");
        ClusterMetadata fullAgain = alter("transactional_mode = 'full'");
        ClusterMetadata offAgain = alter("transactional_mode = 'off'");
        epochs.forEach(history::add);

        assertTrue(canReadAndWrite(full));
        assertFalse(canReadAndWrite(off));
        // Accord can't read before the data has been repaired
        assertFalse(canReadAndWrite(fullAgain));
        assertFalse(canReadAndWrite(offAgain));
    }

    @Test
    public void testSafeToRead()
    {
        create("off");
        ClusterMetadata started = alter("transactional_mode = 'full'");
        ClusterMetadata repaired = repairData(started);
        history.add(started);
        history.add(repaired);

        assertFalse(canReadAndWrite(started));
        assertTrue(canReadAndWrite(repaired));
    }

    @Test
    public void testChangesWithoutMigration()
    {
        ClusterMetadata created = create("full");
        ClusterMetadata altered = alter("comment = 'x'");
        epochs.forEach(history::add);

        assertTrue(canReadAndWrite(created));
        assertTrue(canReadAndWrite(altered));
    }

    @Test
    public void testDrop()
    {
        ClusterMetadata created = create("full");
        TableId id = currentTableMetadata().id;
        ClusterMetadata dropped = withoutTable(created);
        history.add(created);
        history.add(dropped);

        assertTrue(history.get(id, created.epoch.getEpoch()).isOnAccord());
        assertFalse(history.get(id, dropped.epoch.getEpoch()).isOnAccord());
    }

    /**
     * The node caught up with a snapshot. It only doesn't know the states of the tables that have changed meanwhile.
     */
    @Test
    public void testSkippedEpochs()
    {
        ClusterMetadata unchangedCreated = create("full");
        TableId unchanged = currentTableMetadata().id;
        ClusterMetadata before = create("full");
        ClusterMetadata off = alter("transactional_mode = 'off'");
        ClusterMetadata after = alter("comment = 'x'");
        TableId changed = currentTableMetadata().id;
        history.add(unchangedCreated);
        history.add(before);
        history.add(after);

        assertTrue(history.get(unchanged, off.epoch.getEpoch()).isOnAccord());
        assertTrue(canReadAndWrite(before));
        assertFalse(history.isKnown(changed, off.epoch.getEpoch()));
        assertFalse(canReadAndWrite(after));
        assertFalse(history.isKnown(changed, after.epoch.getEpoch() + 1));
    }

    /**
     * The end of a migration doesn't change the epoch of the table
     */
    @Test
    public void testMigrationFinishedInSkippedEpochs()
    {
        ClusterMetadata before = create("full");
        ClusterMetadata off = alter("transactional_mode = 'off'");
        ClusterMetadata finished = finishMigrationToPaxos(off);
        history.add(before);
        history.add(finished);

        assertTrue(canReadAndWrite(before));
        assertFalse(isKnown(off));
        assertTrue(isKnown(finished));
        assertFalse(canReadAndWrite(finished));
    }

    /**
     * The table had left Accord before, and came back and was dropped in the skipped epochs
     */
    @Test
    public void testDropInSkippedEpochs()
    {
        create("full");
        ClusterMetadata finished = finishMigrationToPaxos(alter("transactional_mode = 'off'"));
        epochs.forEach(history::add);
        history.add(finished);

        // has the epoch of the finished migration
        alter("comment = 'x'");
        ClusterMetadata full = alter("transactional_mode = 'full'");
        ClusterMetadata dropped = withoutTable(alter("comment = 'y'"));
        history.add(dropped);

        assertTrue(isKnown(finished));
        assertFalse(isKnown(full));
        assertTrue(isKnown(dropped));
    }

    @Test
    public void testSkippedEpochsStayUnknown()
    {
        ClusterMetadata before = create("off");
        ClusterMetadata full = alter("transactional_mode = 'full'");
        ClusterMetadata finished = finishMigrationToPaxos(alter("transactional_mode = 'off'"));
        history.add(before);
        history.add(finished);
        assertFalse(isKnown(full));

        // has the epoch of the finished migration
        alter("comment = 'x'");
        history.add(alter("transactional_mode = 'full'"));
        assertFalse(isKnown(full));
        assertTrue(isKnown(before));
    }

    @Test
    public void testTruncate()
    {
        create("off");
        alter("comment = 'x'");
        ClusterMetadata full = alter("transactional_mode = 'full'");
        ClusterMetadata repaired = repairData(full);
        epochs.forEach(history::add);
        history.add(repaired);

        // the state of this epoch began earlier
        history.truncateBefore(repaired.epoch);
        assertTrue(canReadAndWrite(repaired));
        assertFalse(isKnown(full));
    }

    private ClusterMetadata create(String mode)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = '" + mode + '\'');
        return current();
    }

    private ClusterMetadata alter(String options)
    {
        alterTable("ALTER TABLE %s WITH " + options);
        return current();
    }

    private ClusterMetadata current()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        epochs.add(metadata);
        return metadata;
    }

    private ClusterMetadata repairData(ClusterMetadata metadata)
    {
        IPartitioner partitioner = metadata.partitioner;
        List<Range<Token>> all = Collections.singletonList(new Range<>(partitioner.getMinimumToken(), partitioner.getMinimumToken()));
        ConsensusMigrationState repaired = metadata.consensusMigrationState.withRangesRepairedAtEpoch(currentTableMetadata(), all, metadata.epoch, new ConsensusMigrationRepairType(true, false, false));
        return metadata.transformer().with(repaired).build().metadata;
    }

    // a DROP waits for Accord, which isn't running here
    private ClusterMetadata withoutTable(ClusterMetadata metadata)
    {
        Keyspaces keyspaces = metadata.schema.getKeyspaces();
        KeyspaceMetadata keyspace = keyspaces.getNullable(KEYSPACE);
        keyspaces = keyspaces.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.without(currentTable())));
        ConsensusMigrationState migrationState = metadata.consensusMigrationState.withMigrationsRemovedFor(Collections.singleton(currentTableMetadata().id));
        return metadata.transformer().with(new DistributedSchema(keyspaces)).with(migrationState).build().metadata;
    }

    private ClusterMetadata finishMigrationToPaxos(ClusterMetadata metadata)
    {
        IPartitioner partitioner = metadata.partitioner;
        NormalizedRanges<Token> all = normalizedRanges(Collections.singletonList(new Range<>(partitioner.getMinimumToken(), partitioner.getMinimumToken())));
        return new MaybeFinishConsensusMigrationForTableAndRange(KEYSPACE, currentTable(), NormalizedRanges.empty(), all, metadata.epoch, false, false, true)
               .execute(metadata).success().metadata;
    }

    private boolean isKnown(ClusterMetadata metadata)
    {
        return history.isKnown(currentTableMetadata().id, metadata.epoch.getEpoch());
    }

    private boolean canReadAndWrite(ClusterMetadata metadata)
    {
        Epoch epoch = metadata.epoch;
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        return ConsensusRequestRouter.instance.isKeyManagedByAccordForReadAndWrite(history.get(currentTableMetadata().id, epoch.getEpoch()), key);
    }
}
