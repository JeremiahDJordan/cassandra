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
package org.apache.cassandra.distributed.test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.FutureUtils.waitOn;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Nodes moved from storage_compatibility_mode CASSANDRA_4 to UPGRADING, then NONE: the record of the last
 * compatibility mode, the schema version over Apache's schema columns while a node runs at messaging version 12, the
 * schema changes, features and sstable formats of the Apache upgrade path, Apache's node tables in UPGRADING, and a
 * start in CASSANDRA_4 after UPGRADING and after NONE.
 */
public class ApacheUpgradePathTest extends TestBaseImpl
{
    @Test
    public void testRoll() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("storage_compatibility_mode", "CASSANDRA_4"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, a int, b int)"));
            String or = withKeyspace("SELECT * FROM %s.tbl WHERE a = 1 OR b = 1 ALLOW FILTERING");
            String sai = withKeyspace("CREATE CUSTOM INDEX ON %s.tbl(a) USING 'StorageAttachedIndex'");

            // from its first schema load, the node in UPGRADING has the version over Apache's schema columns
            UUID modeVersion = cluster.get(1).schemaVersion();
            long mark = cluster.get(1).logs().mark();
            restart(cluster.get(1), "UPGRADING");
            assertThat(cluster.get(1).logs().grep(mark, "Schema updated: ").getResult().get(0)).contains("--> " + modeVersion);
            assertThat(record(cluster.get(1))).isEqualTo("CASSANDRA_4");
            awaitSchemaAgreement(cluster);
            assertThatThrownBy(() -> cluster.coordinator(1).execute(or, ALL)).hasMessageContaining("The OR operator is not supported");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(sai, ALL)).hasMessageContaining("index org.apache.cassandra.index.sai.StorageAttachedIndex");
            assertThat(localTableGossipGeneration(cluster.get(1))).isEqualTo(cluster.get(1).callOnInstance(() -> Nodes.local().get().getGossipGeneration()));

            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, a, b) VALUES (1, 1, 1)"));
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).runOnInstance(() -> {
                SSTableReader reader = ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").getLiveSSTables().iterator().next();
                assertThat(reader.descriptor.formatType).isEqualTo(SSTableFormat.Type.BIG);
                assertThat(reader.descriptor.id).isInstanceOf(UUIDBasedSSTableId.class);
            });

            // back in CASSANDRA_4, the node warns of the table whose sstable Apache Cassandra 4.0 can't read
            mark = cluster.get(1).logs().mark();
            restart(cluster.get(1), "CASSANDRA_4");
            assertThat(cluster.get(1).logs().grep(mark, "This node holds data Apache Cassandra 4.0 can't read").getResult())
            .anyMatch(line -> line.matches(".* " + KEYSPACE + "\\.tbl[,;].*"));
            restart(cluster.get(1), "UPGRADING");
            awaitSchemaAgreement(cluster);
            UUID apacheColumnsVersion = cluster.get(1).schemaVersion();

            // the last node at 12 moves to UPGRADING, which ends the path
            restart(cluster.get(2), "UPGRADING");
            awaitSchemaAgreement(cluster);
            assertThat(cluster.get(1).schemaVersion()).isNotEqualTo(apacheColumnsVersion);
            cluster.coordinator(1).execute(or, ALL);
            cluster.schemaChange(sai, false, cluster.get(1));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, a, b) VALUES (2, 2, 2)"));
            cluster.get(1).flush(KEYSPACE);
            assertThat(cluster.get(1).callOnInstance(() -> ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").getLiveSSTables().stream()
                                                                           .anyMatch(reader -> reader.descriptor.formatType == SSTableFormat.Type.BTI)))
            .isTrue();

            restart(cluster.get(1), "NONE");
            assertThat(record(cluster.get(1))).isNull();
            assertThat(record(cluster.get(2))).isEqualTo("CASSANDRA_4");
            awaitSchemaAgreement(cluster);

            // a node that ran in NONE has written DataStax-only schema columns
            waitOn(cluster.get(1).shutdown());
            cluster.get(1).config().set("storage_compatibility_mode", "CASSANDRA_4");
            assertThatThrownBy(() -> cluster.get(1).startup()).hasMessageContaining("This node has run outside storage_compatibility_mode CASSANDRA_4");
        }
    }

    private static void restart(IInvokableInstance instance, String mode) throws Exception
    {
        instance.shutdown().get();
        instance.config().set("storage_compatibility_mode", mode);
        instance.startup();
    }

    private static String record(IInvokableInstance instance) throws Exception
    {
        Path file = Paths.get(instance.config().getString("metadata_directory")).resolve(ApacheUpgradePath.FILE);
        return Files.exists(file) ? String.join("", Files.readAllLines(file)).trim() : null;
    }

    private static int localTableGossipGeneration(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            ColumnFamilyStore local = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.LOCAL);
            Row row = Util.getOnlyRow(Util.cmd(local).build());
            return Int32Type.instance.compose(row.getCell(local.metadata().getColumn(ByteBufferUtil.bytes("gossip_generation"))).buffer());
        });
    }

    private static void awaitSchemaAgreement(Cluster cluster)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).schemaVersion().equals(cluster.get(2).schemaVersion()));
    }
}
