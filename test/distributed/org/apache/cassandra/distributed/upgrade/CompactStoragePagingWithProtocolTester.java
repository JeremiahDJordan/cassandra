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

package org.apache.cassandra.distributed.upgrade;

import java.nio.ByteBuffer;
import java.util.List;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.vdurmont.semver4j.Semver;

import org.junit.Test;

import org.apache.cassandra.distributed.api.ConsistencyLevel;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Tests paging over a table with {@code COMPACT STORAGE} in a mixed version cluster using different protocol versions.
 */
public abstract class CompactStoragePagingWithProtocolTester extends UpgradeTestBase
{
    /**
     * The initial version from which we are upgrading.
     */
    protected abstract Semver initialVersion();

    @Test
    public void testPagingWithCompactStorage() throws Throwable
    {
        Object[][] singleClustering = { row("0", "01", "v"),
                                        row("0", "02", "v"),
                                        row("1", "01", "v"),
                                        row("1", "02", "v") };
        Object[][] multipleClusterings = { row("0", "01", "10", "v"),
                                           row("0", "01", "20", "v"),
                                           row("0", "02", "10", "v"),
                                           row("0", "02", "20", "v"),
                                           row("1", "01", "10", "v") };
        Object[][] withoutClustering = { row("3", "v1", "v2"),
                                         row("2", "v1", "v2"),
                                         row("1", "v1", "v2") };

        new TestCase()
        .nodes(2)
        .nodesToUpgrade(1)
        .singleUpgradeToCurrentFrom(initialVersion())
        .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL))
        .setup(c -> {
            c.schemaChange(withKeyspace("CREATE TABLE %s.single_clustering (pk text, ck text, v text, " +
                                        "PRIMARY KEY (pk, ck)) WITH COMPACT STORAGE"));
            c.schemaChange(withKeyspace("CREATE TABLE %s.multiple_clusterings (pk text, ck1 text, ck2 text, v text, " +
                                        "PRIMARY KEY (pk, ck1, ck2)) WITH COMPACT STORAGE"));
            c.schemaChange(withKeyspace("CREATE TABLE %s.without_clustering (pk text PRIMARY KEY, v1 text, v2 text) WITH COMPACT STORAGE"));
            for (Object[] row : singleClustering)
                c.coordinator(1).execute(withKeyspace("INSERT INTO %s.single_clustering (pk, ck, v) VALUES (?, ?, ?)"), ConsistencyLevel.ALL, row);
            for (Object[] row : multipleClusterings)
                c.coordinator(1).execute(withKeyspace("INSERT INTO %s.multiple_clusterings (pk, ck1, ck2, v) VALUES (?, ?, ?, ?)"), ConsistencyLevel.ALL, row);
            for (Object[] row : withoutClustering)
                c.coordinator(1).execute(withKeyspace("INSERT INTO %s.without_clustering (pk, v1, v2) VALUES (?, ?, ?)"), ConsistencyLevel.ALL, row);
        })
        .runAfterNodeUpgrade((cluster, node) -> {
            assertRowsWithAllProtocolVersions("single_clustering", singleClustering);
            assertRowsWithAllProtocolVersions("multiple_clusterings", multipleClusterings);
            assertRowsWithAllProtocolVersions("without_clustering", withoutClustering);
        })
        .run();
    }

    private void assertRowsWithAllProtocolVersions(String table, Object[]... rows)
    {
        String query = withKeyspace("SELECT * FROM %s.") + table;
        assertRows(query, ProtocolVersion.V3, rows);
        assertRows(query, ProtocolVersion.V4, rows);
        assertRows(query, ProtocolVersion.V5, rows);
    }

    private static void assertRows(String query, ProtocolVersion protocolVersion, Object[]... expectedRows)
    {
        Cluster.Builder builder = com.datastax.driver.core.Cluster.builder()
                                                                  .addContactPoint("127.0.0.1")
                                                                  .withProtocolVersion(protocolVersion);
        try (com.datastax.driver.core.Cluster cluster = builder.build();
             Session session = cluster.connect())
        {
            Statement stmt = new SimpleStatement(query);
            stmt.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ALL);
            stmt.setFetchSize(1);

            ResultSet result = session.execute(stmt);
            List<Row> actualRows = result.all();
            assertEquals(expectedRows.length, actualRows.size());

            ColumnDefinitions columnDefs = result.getColumnDefinitions();
            com.datastax.driver.core.ProtocolVersion driverProtocolVersion =
            com.datastax.driver.core.ProtocolVersion.fromInt(protocolVersion.toInt());

            for (int rowIndex = 0; rowIndex < expectedRows.length; rowIndex++)
            {
                Object[] expectedRow = expectedRows[rowIndex];
                Row actualRow = actualRows.get(rowIndex);

                assertEquals(expectedRow.length, actualRow.getColumnDefinitions().size());

                for (int columnIndex = 0; columnIndex < columnDefs.size(); columnIndex++)
                {
                    DataType type = columnDefs.getType(columnIndex);
                    ByteBuffer expectedByteValue = cluster.getConfiguration()
                                                          .getCodecRegistry()
                                                          .codecFor(type)
                                                          .serialize(expectedRow[columnIndex], driverProtocolVersion);
                    ByteBuffer actualValue = actualRow.getBytesUnsafe(columnDefs.getName(columnIndex));
                    assertEquals(expectedByteValue, actualValue);
                }
            }
        }
    }
}
