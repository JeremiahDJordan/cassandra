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

package org.apache.cassandra.index.sai.cql;

import java.util.Collections;
import java.util.List;
import java.util.UUID;

import com.google.common.collect.ContiguousSet;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What paging an SAI {@code ORDER BY} query needs. A query that lacks it returns up to the top-K limit in a single
 * page, as without paging, and is refused if it asks for more.
 */
public class OrderByDeepPagingRequirementsTest extends SAITester
{
    private static final String USER = "paging_user";
    private static final String PASSWORD = "paging_password";
    private static final String QUERY = "SELECT ck FROM %s ORDER BY price";

    private static StorageCompatibilityMode savedMode;

    @BeforeClass
    public static void requireUsers()
    {
        // the authentication setup depends on the mode
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void createRows() throws Throwable
    {

        useSuperUser();
        executeNet(String.format("CREATE USER IF NOT EXISTS %s WITH PASSWORD '%s'", USER, PASSWORD));
        executeNet("GRANT SELECT, SELECT_MASKED ON ALL KEYSPACES TO " + USER);
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 30; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (0, ?, ?)", i, i % 4);
    }

    @After
    public void restoreSettings() throws Throwable
    {
        useSuperUser();
        executeNet("DROP USER IF EXISTS " + USER);
    }

    @AfterClass
    public static void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private void assertPaged(ProtocolVersion version)
    {
        ResultSet rows = executeNetWithPaging(version, QUERY + " LIMIT 20", 7);
        assertThat(rows.getAvailableWithoutFetching()).isEqualTo(7);
        assertThat(rows.all()).hasSize(20);
        assertThat(executeNetWithPaging(version, QUERY, 7).all()).hasSize(30);
    }

    private void assertNotPaged(ProtocolVersion version, String refusal)
    {
        assertThat(executeNetWithPaging(version, QUERY + " LIMIT 20", 7).getAvailableWithoutFetching()).isEqualTo(20);
        assertThat(executeNetWithPaging(version, QUERY + " LIMIT 1000", 7).getAvailableWithoutFetching()).isEqualTo(30);
        for (String query : new String[]{ QUERY, QUERY + " LIMIT 1001" })
            assertThatThrownBy(() -> executeNetWithPaging(version, query, 7)).hasMessageContaining(refusal);
    }

    @Test
    public void testProtocolVersion()
    {
        assertPaged(ProtocolVersion.V4);
        assertPaged(ProtocolVersion.V5);
        assertPaged(ProtocolVersion.V3);
    }

    @Test
    public void testMaskedColumns() throws Throwable
    {
        testMaskedColumn("price", "Sorted paging on a masked column requires UNMASK");
        testMaskedColumn("pk", "Sorted paging with a masked primary key requires UNMASK");
        testMaskedColumn("ck", "Sorted paging with a masked primary key requires UNMASK");
    }

    private void testMaskedColumn(String column, String refusal) throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER " + column + " MASKED WITH DEFAULT");
        useUser(USER, PASSWORD);
        assertNotPaged(getDefaultVersion(), refusal);

        useSuperUser();
        assertPaged(getDefaultVersion());
        executeNet("GRANT UNMASK ON ALL KEYSPACES TO " + USER);
        useUser(USER, PASSWORD);
        assertPaged(getDefaultVersion());

        useSuperUser();
        executeNet("REVOKE UNMASK ON ALL KEYSPACES FROM " + USER);
        alterTable("ALTER TABLE %s ALTER " + column + " DROP MASKED");
    }

    @Test
    public void testPageWeightGuardrail()
    {
        useUser(USER, PASSWORD);
        assertPaged(getDefaultVersion());

        Guardrails.instance.setPageWeightThreshold(null, "1MiB");
        try
        {
            assertPaged(getDefaultVersion());
        }
        finally
        {
            Guardrails.instance.setPageWeightThreshold(null, null);
        }
    }

    @Test
    public void testPageWeightGuardrailWithPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        // the rows of a partition are 60 places apart
        for (int i = 0; i < 360; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, ?)", i % 60, i, i);

        useUser(USER, PASSWORD);
        Guardrails.instance.setPageWeightThreshold(null, "1MiB");
        try
        {
            List<Row> rows = executeNet("SELECT ck FROM %s ORDER BY price PER PARTITION LIMIT 2 LIMIT 300").all();
            assertThat(rows).extracting(row -> row.getInt("ck")).containsExactlyElementsOf(ContiguousSet.closedOpen(0, 120));
        }
        finally
        {
            Guardrails.instance.setPageWeightThreshold(null, null);
        }
    }

    /**
     * This doesn't run the queries because the peer is fake. It only exists in the token metadata and the messaging versions.
     */
    @Test
    public void testPeerVersion() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.updateHostId(UUID.randomUUID(), peer);
        metadata.updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), peer);
        try
        {
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_22);
            assertThat(getQuery(QUERY + " LIMIT 1000", ConsistencyLevel.ONE).limits().count()).isEqualTo(1000);
            assertThatThrownBy(() -> getQuery(QUERY + " LIMIT 1001", ConsistencyLevel.ONE))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Sorted paging requires all participating nodes to support DS 23");
            assertThat(getQuery(QUERY + " LIMIT 1001", ConsistencyLevel.NODE_LOCAL).limits().count()).isEqualTo(1001);

            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_23);
            assertThat(getQuery(QUERY + " LIMIT 1001", ConsistencyLevel.ONE).limits().count()).isEqualTo(1001);
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
            metadata.removeEndpoint(peer);
        }
    }

    private ReadQuery getQuery(String query, ConsistencyLevel consistency)
    {
        SelectStatement select = (SelectStatement) parseStatement(query);
        QueryOptions options = QueryOptions.create(consistency, Collections.emptyList(), false, PageSize.inRows(7), null, null, ProtocolVersion.CURRENT, KEYSPACE);
        return select.getQuery(options, FBUtilities.nowInSeconds());
    }
}
