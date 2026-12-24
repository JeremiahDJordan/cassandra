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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.function.LongSupplier;

import com.google.common.base.Strings;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.SinglePartitionPager;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node starts or stops announcing DataStax 5.0 while a page is read, right after the first read command of the page
 * was made: the page is still counted one way, by its reads and by its pager, and no row is lost. A static row larger
 * than the page tells the two counts apart.
 */
public class BytePagingCountSwitchTest extends CQLTester
{
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.99");
    private static final int ROWS = 10;
    private static final int PAGE_BYTES = 128;
    // a page that holds both partitions, but for their static rows
    private static final int IN_PAGE_BYTES = 8 * PAGE_BYTES;

    private PageSize previousSubPageSize;
    private static volatile int switchedVersion;

    @Before
    public void setUp() throws Throwable
    {
        requireNetwork();
        previousSubPageSize = DatabaseDescriptor.getAggregationSubPageSize();
        ClusterMetadata metadata = ClusterMetadata.current();
        if (metadata.directory.peerId(PEER) == null)
        {
            NodeVersion old = new NodeVersion(new CassandraVersion("5.0.10"), Version.OLD);
            Directory directory = metadata.directory.with(new NodeAddresses(PEER), new Location("dc1", "rack1"), old);
            ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
        }
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, PRIMARY KEY (pk, ck))");
        for (int pk = 0; pk < 2; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, Strings.repeat("x", 10 * PAGE_BYTES));
            for (int ck = 0; ck < ROWS; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 0)", pk, ck);
        }
    }

    @After
    public void tearDown()
    {
        Injections.deleteAll();
        MessagingService.instance().versions.reset(PEER);
        DatabaseDescriptor.setAggregationSubPageSize(previousSubPageSize);
    }

    /** Called by the injection once a pager made a read command. */
    public static void peerSwitchesVersion()
    {
        MessagingService.instance().versions.set(PEER, switchedVersion);
    }

    @Test
    public void testSwitchWhileAPageIsRead() throws Throwable
    {
        Injection switchAfterCommand = Injections.newCustom("switch_after_page_command")
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(SinglePartitionPager.class)
                                                                        .onMethod("nextPageReadQuery")
                                                                        .atExit())
                                                 .add(ActionBuilder.newActionBuilder().actions()
                                                                   .doAction(Expression.expr(BytePagingCountSwitchTest.class.getName())
                                                                                       .method("peerSwitchesVersion").args()))
                                                 .build();
        Injections.Counter commands = Injections.newCounter("page_commands")
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass(SinglePartitionPager.class)
                                                                       .onMethod("nextPageReadQuery"))
                                                .build();
        Injections.inject(switchAfterCommand, commands);

        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            switchVersion(MessagingService.VERSION_DS_30, MessagingService.VERSION_DS_22);
            assertThat(readAll(client, "SELECT * FROM %s WHERE pk = 0")).isEqualTo(ROWS);

            switchVersion(MessagingService.VERSION_DS_30, MessagingService.VERSION_DS_22);
            assertThat(readAll(client, "SELECT * FROM %s WHERE pk IN (0, 1)")).isEqualTo(2 * ROWS);

            // the reads of all the partitions of the first page count as DataStax 5.0, as without the switch
            switchVersion(MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_22);
            int firstPage = firstPage(client, "SELECT * FROM %s WHERE pk IN (0, 1)");
            switchVersion(MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30);
            assertThat(firstPage(client, "SELECT * FROM %s WHERE pk IN (0, 1)")).isEqualTo(firstPage).isEqualTo(2 * ROWS);

            // all the subpages of an aggregation count as DataStax 5.0, as without the switch
            DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(PAGE_BYTES));
            assertSubPagesAsWithoutSwitch(commands, () -> count(client), ROWS);
            assertSubPagesAsWithoutSwitch(commands, () -> groups(client), ROWS);

            switchVersion(MessagingService.VERSION_DS_30, MessagingService.VERSION_DS_22);
            assertThat(count(client)).isEqualTo(ROWS);
        }
    }

    /** The peer announces the first version, and the second one once a pager made a read command. */
    private static void switchVersion(int version, int switched)
    {
        MessagingService.instance().versions.set(PEER, version);
        switchedVersion = switched;
    }

    private int firstPage(SimpleClient client, String query)
    {
        return rows(client.execute(new QueryMessage(formatQuery(query), options(PageSize.inBytes(IN_PAGE_BYTES), null)))).result.rows.size();
    }

    /** The aggregation reads the same subpages when the peer stops announcing DataStax 5.0 during it. */
    private static void assertSubPagesAsWithoutSwitch(Injections.Counter commands, LongSupplier aggregation, long result)
    {
        switchVersion(MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_22);
        commands.reset();
        assertThat(aggregation.getAsLong()).isEqualTo(result);
        long subPages = commands.get();
        switchVersion(MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30);
        commands.reset();
        assertThat(aggregation.getAsLong()).isEqualTo(result);
        assertThat(commands.get()).isEqualTo(subPages);
    }

    private long groups(SimpleClient client)
    {
        return rows(client.execute(new QueryMessage(formatQuery("SELECT ck, count(*) FROM %s WHERE pk = 0 GROUP BY ck"), options(PageSize.NONE, null)))).result.rows.size();
    }

    private long count(SimpleClient client)
    {
        ResultMessage.Rows count = rows(client.execute(new QueryMessage(formatQuery("SELECT count(*) FROM %s WHERE pk = 0"), options(PageSize.NONE, null))));
        return ByteBufferUtil.toLong(ByteBuffer.wrap(count.result.rows.get(0).get(0)));
    }

    /** Reads every page of the given query in byte pages, and returns the number of rows. */
    private int readAll(SimpleClient client, String query)
    {
        int rows = 0;
        PagingState state = null;
        do
        {
            ResultMessage.Rows page = rows(client.execute(new QueryMessage(formatQuery(query), options(PageSize.inBytes(PAGE_BYTES), state))));
            rows += page.result.rows.size();
            state = page.result.metadata.getPagingState();
        }
        while (state != null);
        return rows;
    }

    private static ResultMessage.Rows rows(org.apache.cassandra.transport.Message.Response response)
    {
        assertThat(response).isInstanceOf(ResultMessage.Rows.class);
        return (ResultMessage.Rows) response;
    }

    private static QueryOptions options(PageSize pageSize, PagingState state)
    {
        return QueryOptions.create(ConsistencyLevel.ONE, Collections.emptyList(), false, pageSize, state, null,
                                   ProtocolVersion.CURRENT, null);
    }
}
