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

import java.net.UnknownHostException;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/**
 * In the DSE storage compatibility modes a prepared statement's ID is the hash of the client's keyspace and the query,
 * as DSE computes it, whatever the release versions of the other nodes, and is the only ID it is cached under.
 * Other modes return the IDs that {@link QueryProcessor#useNewPreparedStatementBehaviour} selects.
 */
public class DsePreparedStatementsTest extends CQLTester
{
    private StorageCompatibilityMode storageModeBefore;
    private boolean forceNewIdsBefore;
    private boolean newIdsBefore;

    @Before
    public void save() throws IllegalAccessException, UnknownHostException
    {
        // a node of a release below 4.0.2, as DSE nodes are, for which the other modes keep the earlier IDs
        ClusterMetadataTestHelper.register(InetAddressAndPort.getByName("127.0.0.79"), "dc1", "rack1",
                                           new NodeVersion(new CassandraVersion("4.0.0"), NodeVersion.CURRENT_METADATA_VERSION));
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        forceNewIdsBefore = DatabaseDescriptor.getForceNewPreparedStatementBehaviour();
        newIdsBefore = (boolean) FieldUtils.readField(QueryProcessor.instance, "newPreparedStatementBehaviour", true);
        setIdPolicy(false);
    }

    @After
    public void restore() throws IllegalAccessException
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        DatabaseDescriptor.setForceNewPreparedStatementBehaviour(forceNewIdsBefore);
        FieldUtils.writeField(QueryProcessor.instance, "newPreparedStatementBehaviour", newIdsBefore, true);
    }

    @Test
    public void testIdPerMode() throws IllegalAccessException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String unqualified = "SELECT v FROM " + currentTable() + " WHERE k = ?";
        String qualified = "SELECT v FROM " + KEYSPACE + '.' + currentTable() + " WHERE k = ?";

        for (boolean newIds : new boolean[]{ false, true })
        {
            setIdPolicy(newIds);
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                boolean dseIds = mode.isDse();
                assertId(mode, unqualified, KEYSPACE, dseIds || newIds ? KEYSPACE + unqualified : unqualified);
                assertId(mode, qualified, KEYSPACE, dseIds || !newIds ? KEYSPACE + qualified : qualified);
                assertId(mode, qualified, null, qualified);
            }
        }
    }

    @Test
    public void testPreload()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String unqualified = "SELECT v FROM " + currentTable() + " WHERE k = ?";
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            QueryProcessor.clearPreparedStatements(false);
            QueryProcessor.instance.prepare(unqualified, ClientState.forInternalCalls(KEYSPACE));
            QueryProcessor.clearPreparedStatements(true);
            QueryProcessor.instance.preloadPreparedStatements();

            assertNotNull(mode.name(), QueryProcessor.instance.getPrepared(MD5Digest.compute(KEYSPACE + unqualified)));
            if (mode.isDse())
                assertNull(mode.name(), QueryProcessor.instance.getPrepared(MD5Digest.compute(unqualified)));
            else
                assertNotNull(mode.name(), QueryProcessor.instance.getPrepared(MD5Digest.compute(unqualified)));
        }
    }

    @Test
    public void testUnqualifiedWithoutKeyspace() throws IllegalAccessException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String unqualified = "SELECT v FROM " + currentTable() + " WHERE k = ?";
        for (boolean newIds : new boolean[]{ false, true })
        {
            setIdPolicy(newIds);
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                // a client prepares it with a keyspace: outside the DSE modes it is also cached under the hash of
                // the query alone
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                QueryProcessor.clearPreparedStatementsCache();
                QueryProcessor.instance.prepare(unqualified, ClientState.forInternalCalls(KEYSPACE));
                MD5Digest queryAlone = MD5Digest.compute(unqualified);
                if (mode.isDse())
                    assertNull(mode.name(), QueryProcessor.instance.getPrepared(queryAlone));
                else
                    assertNotNull(mode.name(), QueryProcessor.instance.getPrepared(queryAlone));

                // another client prepares it without a keyspace
                ClientState noKeyspace = ClientState.forInternalCalls();
                if (mode.isDse() || newIds)
                    assertThatThrownBy(() -> QueryProcessor.instance.prepare(unqualified, noKeyspace))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessageContaining("No keyspace has been specified");
                else
                    assertEquals(mode.name(),
                                 MD5Digest.compute(unqualified),
                                 QueryProcessor.instance.prepare(unqualified, noKeyspace).statementId);
            }
        }
    }

    private static void setIdPolicy(boolean newIds) throws IllegalAccessException
    {
        FieldUtils.writeField(QueryProcessor.instance, "newPreparedStatementBehaviour", false, true);
        DatabaseDescriptor.setForceNewPreparedStatementBehaviour(newIds);
        assertEquals(newIds, QueryProcessor.instance.useNewPreparedStatementBehaviour());
    }

    private static void assertId(StorageCompatibilityMode mode, String query, String keyspace, String hashed)
    {
        QueryProcessor.clearPreparedStatementsCache();
        ClientState state = keyspace == null ? ClientState.forInternalCalls() : ClientState.forInternalCalls(keyspace);
        MD5Digest expected = MD5Digest.compute(hashed);
        assertEquals(mode.name(), expected, QueryProcessor.instance.prepare(query, state).statementId);
        if (mode.isDse())
        {
            assertEquals(mode.name(), 1, QueryProcessor.preparedStatementsCount());
            // DSE returns the same ID for a statement already prepared
            assertEquals(mode.name(), expected, QueryProcessor.instance.prepare(query, state).statementId);
        }
    }
}
