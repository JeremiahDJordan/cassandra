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

package org.apache.cassandra.repair;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.repair.messages.ValidationResponse;
import org.apache.cassandra.repair.state.ValidationState;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.MerkleTrees;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Merkle trees of the sstables a DSE 6.8.66 node wrote, against the trees that node built for them (see
 * {@code test/data/dse-compat/README.md}): equal in storage_compatibility_mode DSE_6_8 and DSE_6_9, different without
 * the modes.
 */
public class DseModeValidatorTest extends CQLTester
{
    private static final Token TOKEN = new Murmur3Partitioner.LongToken(-9000000000000000000L);
    // as DSE created them; the test configuration's default_compaction is UnifiedCompactionStrategy, which DSE doesn't load
    private static final String STCS = "compaction = {'class': 'SizeTieredCompactionStrategy'}";

    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setPartitioner()
    {
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @After
    public void restoreMode()
    {
        if (mode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testTreesOfDseSSTables() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        Path fixtures = DseFixtures.ROOT.resolve("repair").resolve("dse-6.8.66");
        // the nowInSec of the validation requests the DSE node answered
        long nowInSec = 1796571787;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        schemaChange("CREATE KEYSPACE g WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TYPE g.u (a int, b text, c int)");
        schemaChange("CREATE TABLE g.t (k int, c int, s int static, v int, txt text, st set<int>, mp map<int, text>, fu frozen<u>, nu u, fl frozen<list<int>>, PRIMARY KEY (k, c)) WITH " + STCS);
        schemaChange("CREATE TABLE g.d (k int, c int, v int, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC) AND " + STCS);
        schemaChange("CREATE TABLE g.p (k int PRIMARY KEY, v int, w text) WITH " + STCS);
        schemaChange("CREATE TABLE g.e (k int, c int, v int, l list<int>, PRIMARY KEY (k, c)) WITH " + STCS);
        schemaChange("CREATE TABLE g.n (k int, c int, n counter, PRIMARY KEY (k, c)) WITH " + STCS);
        for (ColumnFamilyStore cfs : Keyspace.open("g").getColumnFamilyStores())
            assertThat(cfs.importNewSSTables(Collections.singleton(fixtures.resolve(cfs.name).toString()), false, false, false, false, false, false, true)).isEmpty();

        Map<String, MerkleTrees> dseTrees = dseTrees(fixtures);
        assertThat(dseTrees.keySet()).containsExactlyInAnyOrder("t", "d", "p", "e", "n");
        for (Map.Entry<String, MerkleTrees> entry : dseTrees.entrySet())
        {
            MerkleTrees trees = validate(Keyspace.open("g").getColumnFamilyStore(entry.getKey()), nowInSec);
            assertThat(MerkleTrees.difference(trees, entry.getValue())).as(entry.getKey()).isEmpty();
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        assertThat(MerkleTrees.difference(validate(Keyspace.open("g").getColumnFamilyStore("t"), nowInSec), dseTrees.get("t"))).isEmpty();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(MerkleTrees.difference(validate(Keyspace.open("g").getColumnFamilyStore("p"), nowInSec), dseTrees.get("p"))).isNotEmpty();
    }

    // the trees in the VALIDATION_COMPLETE messages the DSE node sent, at messaging version 12
    private static Map<String, MerkleTrees> dseTrees(Path fixtures) throws Exception
    {
        Map<String, MerkleTrees> trees = new HashMap<>();
        for (File file : fixtures.resolve("trees").toFile().listFiles())
        {
            byte[] bytes = Hex.hexToBytes(new String(Files.readAllBytes(file.toPath()), StandardCharsets.US_ASCII).trim());
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                ValidationResponse response = ValidationResponse.serializer.deserialize(in, MessagingService.VERSION_3014);
                assertThat(response.success()).isTrue();
                trees.put(response.desc.columnFamily, response.trees);
            }
        }
        return trees;
    }

    private static MerkleTrees validate(ColumnFamilyStore cfs, long nowInSec) throws Exception
    {
        TimeUUID parent = nextTimeUUID();
        RepairJobDesc desc = new RepairJobDesc(parent, nextTimeUUID(), cfs.getKeyspaceName(), cfs.getTableName(), Collections.singletonList(new Range<>(TOKEN, TOKEN)));
        InetAddressAndPort initiator = InetAddressAndPort.getByName("127.0.0.2");
        ActiveRepairService.instance().registerParentRepairSession(parent, initiator, Collections.singletonList(cfs), desc.ranges, false,
                                                                   ActiveRepairService.UNREPAIRED_SSTABLE, false, PreviewKind.NONE);
        CompletableFuture<Message> response = new CompletableFuture<>();
        MessagingService.instance().outboundSink.add((message, to) -> {
            response.complete(message);
            return false;
        });
        try
        {
            Validator validator = new Validator(SharedContext.Global.instance, new ValidationState(Clock.Global.clock(), desc, initiator),
                                                nowInSec, true, false, PreviewKind.NONE);
            ValidationManager.instance.submitValidation(cfs, validator).get(1, TimeUnit.MINUTES);
            return ((ValidationResponse) response.get(1, TimeUnit.MINUTES).payload).trees;
        }
        finally
        {
            MessagingService.instance().outboundSink.clear();
            ActiveRepairService.instance().removeParentRepairSession(parent);
        }
    }
}
