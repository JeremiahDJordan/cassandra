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

package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;


import static org.assertj.core.api.Assertions.assertThat;

@RunWith(Parameterized.class)
public class BytePagingUpgradeTest extends CQLTester
{
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.99");
    private static final InetAddressAndPort LOCAL_PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.98");
    private static final InetAddressAndPort REMOTE_PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.97");

    /**
     * The messaging versions of the nodes that don't read the bytes limit of a page: Apache 4.x and 5.0, and DataStax
     * pinned to them.
     */
    @Parameterized.Parameters(name = "oldVersion={0}")
    public static Collection<Object[]> versions()
    {
        return Arrays.asList(new Object[]{ MessagingService.VERSION_40 }, new Object[]{ MessagingService.VERSION_50 });
    }

    @Parameterized.Parameter
    public int oldVersion;

    private PageSize previousSubPageSize;

    @BeforeClass
    public static void enableNodeLocalQueries()
    {
        CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES.setBoolean(true);
    }

    @Before
    public void setupUpgrade()
    {
        previousSubPageSize = DatabaseDescriptor.getAggregationSubPageSize();
        DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1));
        createTable("CREATE TABLE %s (pk int, ck int, PRIMARY KEY (pk, ck))");
        for (int i = 0; i < 5; i++)
            execute("INSERT INTO %s (pk, ck) VALUES (0, ?)", i);
        requireNetwork();
    }

    @After
    public void restoreSubPageSize()
    {
        DatabaseDescriptor.setAggregationSubPageSize(previousSubPageSize);
        MessagingService.instance().versions.reset(PEER);
        MessagingService.instance().versions.reset(LOCAL_PEER);
        MessagingService.instance().versions.reset(REMOTE_PEER);
    }

    @Test
    public void testBytePagingFallsBackDuringUpgrade() throws Exception
    {
        // TRIGGER: a recorded peer still speaks the messaging version of 4.x or 5.0, whether or not it is live.
        setPeerVersion(oldVersion);
        String query = formatQuery("SELECT * FROM %s WHERE pk = 0");

        // HARNESS: send both QUERY and EXECUTE through the native protocol.
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage.Prepared prepared = client.prepare(query);
            for (boolean usePrepared : new boolean[]{ false, true })
            {
                ResultMessage.Rows rowPage = rows(client.execute(request(query, prepared, usePrepared, PageSize.inRows(1), null)));
                assertThat(rowPage.result.rows).hasSize(1);
                assertThat(rowPage.getWarnings()).isNullOrEmpty();
                assertThat(rows(client.execute(request(query, prepared, usePrepared, PageSize.NONE, null))).result.rows).hasSize(5);
                assertRowFallback(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1), null)), 5);

                setPeerVersion(MessagingService.current_version);
                assertThat(rows(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1024), null))).result.rows).hasSize(5);
                ResultMessage.Rows result = rows(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1), null)));
                assertThat(result.result.rows).hasSize(1);
                assertThat(result.getWarnings()).isNullOrEmpty();
                PagingState pagingState = result.result.metadata.getPagingState();
                assertThat(pagingState).isNotNull();

                // ORACLE: a downgrade between pages must preserve availability and continuation.
                setPeerVersion(oldVersion);
                ResultMessage.Rows remaining = assertRowFallback(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1), pagingState)), 4);
                for (int i = 0; i < 4; i++)
                    assertThat(ByteBufferUtil.toInt(ByteBuffer.wrap(remaining.result.rows.get(i).get(1)))).isEqualTo(i + 1);
                assertThat(remaining.result.metadata.getPagingState()).isNull();
            }
        }
    }

    @Test
    public void testFallbackResumesLimitedQuery() throws Exception
    {
        String query = formatQuery("SELECT * FROM %s WHERE pk = 0 LIMIT 3");
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage.Prepared prepared = client.prepare(query);
            for (boolean usePrepared : new boolean[]{ false, true })
            {
                setPeerVersion(MessagingService.current_version);
                ResultMessage.Rows first = rows(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1), null)));
                assertThat(first.result.rows).hasSize(1);
                PagingState state = first.result.metadata.getPagingState();
                assertThat(state).isNotNull();

                // A larger fallback page must not skip the paging state, even when LIMIT fits in one page.
                setPeerVersion(oldVersion);
                ResultMessage.Rows last = assertRowFallback(client.execute(request(query, prepared, usePrepared, PageSize.inBytes(1), state)), 2);
                assertThat(ByteBufferUtil.toInt(ByteBuffer.wrap(last.result.rows.get(0).get(1)))).isEqualTo(1);
                assertThat(ByteBufferUtil.toInt(ByteBuffer.wrap(last.result.rows.get(1).get(1)))).isEqualTo(2);
                assertThat(last.result.metadata.getPagingState()).isNull();
            }
        }
    }

    @Test
    public void testFallbackPagesAreBounded() throws Exception
    {
        for (int i = 5; i < 10001; i++)
            execute("INSERT INTO %s (pk, ck) VALUES (0, ?)", i);
        setPeerVersion(oldVersion);
        String query = formatQuery("SELECT * FROM %s WHERE pk = 0");
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage.Rows first = assertRowFallback(client.execute(new QueryMessage(query, options(PageSize.inBytes(1)))), 10000);
            PagingState state = first.result.metadata.getPagingState();
            assertThat(state).isNotNull();
            ResultMessage.Rows last = assertRowFallback(client.execute(new QueryMessage(query, options(PageSize.inBytes(1), state))), 1);
            assertThat(ByteBufferUtil.toInt(ByteBuffer.wrap(last.result.rows.get(0).get(1)))).isEqualTo(10000);
            assertThat(last.result.metadata.getPagingState()).isNull();
        }
    }

    @Test
    public void testAggregationUsesRowSubpagesDuringUpgrade() throws Exception
    {
        // TRIGGER: byte-sized aggregation subpages are configured during a rolling upgrade.
        setPeerVersion(oldVersion);
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            for (String query : new String[]{ "SELECT count(*) FROM %s WHERE pk = 0",
                                             "SELECT pk, count(*) FROM %s WHERE pk = 0 GROUP BY pk" })
            {
                // HARNESS: actual reads count the subpages while checking the aggregate result.
                // DataStax: the configured byte subpages come before the client's page size, as row subpages here.
                assertThat(aggregationReads(client, query, PageSize.inRows(2))).isEqualTo(1);
                assertThat(aggregationReads(client, query, PageSize.NONE)).isEqualTo(1);
            }
        }
    }

    @Test
    public void testAggregationUsesServerSubPageSizeBeforeClientPageSize() throws Exception
    {
        setPeerVersion(MessagingService.current_version);
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            for (String query : new String[]{ "SELECT count(*) FROM %s WHERE pk = 0",
                                             "SELECT pk, count(*) FROM %s WHERE pk = 0 GROUP BY pk" })
            {
                // ORACLE (DataStax): the configured byte subpages win; without them, the client size applies.
                DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1));
                assertThat(aggregationReads(client, query, PageSize.inRows(2))).isGreaterThanOrEqualTo(5);
                assertThat(aggregationReads(client, query, PageSize.NONE)).isGreaterThanOrEqualTo(5);
                DatabaseDescriptor.setAggregationSubPageSize(PageSize.NONE);
                assertThat(aggregationReads(client, query, PageSize.inRows(2))).isEqualTo(3);
            }
        }
    }

    @Test
    public void testAggregationAtNodeLocalChecksOnlyThisNode() throws Exception
    {
        String query = "SELECT pk, count(*) FROM %s WHERE pk = 0 GROUP BY pk";
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            setPeerVersion(REMOTE_PEER, "dc2", oldVersion);
            assertThat(aggregationReads(client, query, PageSize.NONE, ConsistencyLevel.ONE)).isEqualTo(1);
            assertThat(aggregationReads(client, query, PageSize.NONE, ConsistencyLevel.NODE_LOCAL)).isGreaterThanOrEqualTo(5);

            setPeerVersion(LOCAL_PEER, DatabaseDescriptor.getLocalDataCenter(), oldVersion);
            assertThat(aggregationReads(client, query, PageSize.NONE, ConsistencyLevel.LOCAL_ONE)).isEqualTo(1);
            assertThat(aggregationReads(client, query, PageSize.NONE, ConsistencyLevel.NODE_LOCAL)).isGreaterThanOrEqualTo(5);
        }
    }

    private long aggregationReads(SimpleClient client, String query, PageSize pageSize)
    {
        return aggregationReads(client, query, pageSize, ConsistencyLevel.ONE);
    }

    private long aggregationReads(SimpleClient client, String query, PageSize pageSize, ConsistencyLevel consistency)
    {
        long before = readCount(consistency);
        ResultMessage.Rows result = rows(client.execute(new QueryMessage(formatQuery(query), options(pageSize, null, consistency))));
        assertThat(result.result.rows).hasSize(1);
        assertThat(ByteBufferUtil.toLong(ByteBuffer.wrap(result.result.rows.get(0).get(result.result.rows.get(0).size() - 1)))).isEqualTo(5);
        return readCount(consistency) - before;
    }

    private long readCount(ConsistencyLevel consistency)
    {
        TableMetrics metric = Keyspace.open(keyspace()).getColumnFamilyStore(currentTable()).metric;
        // a NODE_LOCAL read doesn't go through the coordinator
        return consistency == ConsistencyLevel.NODE_LOCAL ? metric.readRequests.getCount()
                                                           : metric.coordinatorReadLatency.tableOrKeyspaceTimer().getCount();
    }

    private static void setPeerVersion(int messagingVersion)
    {
        setPeerVersion(PEER, "dc1", messagingVersion);
    }

    private static void setPeerVersion(InetAddressAndPort peer, String datacenter, int messagingVersion)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (metadata.directory.peerId(peer) == null)
        {
            Directory directory = metadata.directory.with(new NodeAddresses(peer), new Location(datacenter, "rack1"), NodeVersion.CURRENT);
            ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
        }
        MessagingService.instance().versions.set(peer, messagingVersion);
    }

    private static ResultMessage.Rows assertRowFallback(Message.Response response, int expectedRows)
    {
        ResultMessage.Rows result = rows(response);
        assertThat(result.result.rows).hasSize(expectedRows);
        assertThat(result.getWarnings()).anySatisfy(warning -> assertThat(warning).contains("Cassandra 6.0", "10000 rows"));
        return result;
    }

    private static ResultMessage.Rows rows(Message.Response response)
    {
        assertThat(response).isInstanceOf(ResultMessage.Rows.class);
        return (ResultMessage.Rows) response;
    }

    private static Message.Request request(String query, ResultMessage.Prepared prepared, boolean usePrepared, PageSize pageSize, PagingState state)
    {
        return usePrepared ? new ExecuteMessage(prepared.statementId, prepared.resultMetadataId, options(pageSize, state))
                           : new QueryMessage(query, options(pageSize, state));
    }

    private static QueryOptions options(PageSize pageSize)
    {
        return options(pageSize, null);
    }

    private static QueryOptions options(PageSize pageSize, PagingState state)
    {
        return options(pageSize, state, ConsistencyLevel.ONE);
    }

    private static QueryOptions options(PageSize pageSize, PagingState state, ConsistencyLevel consistency)
    {
        return QueryOptions.create(consistency, Collections.emptyList(), false, pageSize, state, null,
                                   ProtocolVersion.CURRENT, null);
    }
}
