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

package org.apache.cassandra.cql3;

import java.util.List;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * In storage_compatibility_mode DSE_6_8 and DSE_6_9 a prepared statement's ID is the hash of the client's keyspace and
 * the query, as DSE 6.8 and 6.9 compute it, whatever the versions of the other nodes.
 */
public class DseModePreparedStatementsTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void startGossiper()
    {
        Gossiper.instance.start(0);
    }

    @AfterClass
    public static void stopGossiper()
    {
        Gossiper.instance.stop();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DatabaseDescriptor.setForceNewPreparedStatementBehaviour(false);
    }

    @Test
    public void testIdPerMode()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String unqualified = "SELECT v FROM " + currentTable() + " WHERE k = ?";
        String qualified = "SELECT v FROM " + KEYSPACE + '.' + currentTable() + " WHERE k = ?";

        // DSE 6.8 and 6.9 gossip release versions below 4.0.2, as Apache 4.0.0 and 4.0.1 do
        Util.setUpgradeFromVersion("4.0.0");
        for (StorageCompatibilityMode mode : List.of(CASSANDRA_4, DSE_6_8, DSE_6_9))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertId(mode, unqualified, KEYSPACE, mode.isDse() ? KEYSPACE + unqualified : unqualified);
            assertId(mode, qualified, KEYSPACE, KEYSPACE + qualified);
            assertId(mode, qualified, null, qualified);
        }

        DatabaseDescriptor.setForceNewPreparedStatementBehaviour(true);
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertId(mode, unqualified, KEYSPACE, KEYSPACE + unqualified);
            assertId(mode, qualified, KEYSPACE, mode.isAnyDse() ? KEYSPACE + qualified : qualified);
            assertId(mode, qualified, null, qualified);
        }
    }

    @Test
    public void testUnqualifiedWithoutKeyspace()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String unqualified = "SELECT v FROM " + currentTable() + " WHERE k = ?";
        for (StorageCompatibilityMode mode : List.of(DSE_6_8, DSE_6_9))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            QueryProcessor.clearPreparedStatementsCache();
            QueryProcessor.instance.prepare(unqualified, ClientState.forInternalCalls(KEYSPACE));
            assertThatThrownBy(() -> QueryProcessor.instance.prepare(unqualified, ClientState.forInternalCalls()))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("No keyspace has been specified");
        }
    }

    private static void assertId(StorageCompatibilityMode mode, String query, String keyspace, String hashed)
    {
        QueryProcessor.clearPreparedStatementsCache();
        ClientState state = keyspace == null ? ClientState.forInternalCalls() : ClientState.forInternalCalls(keyspace);
        MD5Digest expected = MD5Digest.compute(hashed);
        assertEquals(mode.name(), expected, QueryProcessor.instance.prepare(query, state).statementId);
        // DSE nodes return the same ID for a statement already prepared
        if (mode.isAnyDse())
            assertEquals(mode.name(), expected, QueryProcessor.instance.prepare(query, state).statementId);
    }
}
