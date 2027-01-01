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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Searches with {@code track_total_hits} on several nodes, each with a part of the rows.
 */
public class JsonTotalHitsTest extends SortedJsonQueryTester
{
    private static final int NODES = 4;
    private static final int ROWS = 300;
    private static final String TOTAL = ", \"track_total_hits\": true}";
    /** Each with how many of the rows match. */
    private static final Object[][] SEARCHES = {
        { "{\"sort\": [{\"price\": \"asc\"}]", ROWS },
        { "{\"query\": {\"range\": {\"price\": {\"lt\": 100}}}, \"sort\": [{\"price\": \"desc\"}]", 100 },
        { "{\"query\": {\"range\": {\"price\": {\"lt\": 100}}}", 100 },
        { "{\"query\": {\"range\": {\"price\": {\"lt\": 3}}}", 3 },
        { "{\"query\": {\"range\": {\"price\": {\"lt\": 0}}}", 0 },
        { "{\"query\": {\"match\": {\"title\": \"shoe\"}}", ROWS / 2 },
        // more words than stand for the prefix
        { "{\"query\": {\"match_bool_prefix\": {\"title\": {\"query\": \"zo\", \"max_expansions\": 2}}}", ROWS / 2 }
    };

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = init(start(NODES), 2);
        cluster.setUncaughtExceptionsFilter(t -> SortedReadTester.INJECTED.equals(t.getMessage()));
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void reset()
    {
        cluster.filters().reset();
        for (int node = 1; node <= NODES; node++)
            SortedReadTester.failSortedReads(cluster, node, false);
    }

    private void createRows(String note)
    {
        createTable(cluster, "NONE", "{'text_paths': 'title'}");
        for (int i = 0; i < ROWS; i++)
        {
            String title = i % 2 == 0 ? "shoe" : "zo" + (char) ('a' + i % 20);
            cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc, note) VALUES ('k" + i + "', '{\"price\": " + i + ", \"title\": \"" + title + "\"}', '" + note + "')", ConsistencyLevel.ALL);
            if (i == ROWS / 2)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }
    }

    /**
     * @return the ids of the rows, the paging state, and the total or {@code null}
     */
    private static Object[] search(int coordinator, String cql, ConsistencyLevel consistency, int pageSize, byte[] state)
    {
        return cluster.get(coordinator).callOnInstance(() -> {
            ClientState client = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
            QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency.name()), Collections.emptyList(), false, PageSize.inRows(pageSize),
                                                       state == null ? null : PagingState.deserialize(ByteBuffer.wrap(state), ProtocolVersion.CURRENT),
                                                       org.apache.cassandra.db.ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
            ResultMessage.Rows rows = (ResultMessage.Rows) QueryProcessor.getStatement(cql, client).execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
            List<String> ids = new ArrayList<>();
            for (List<ByteBuffer> row : rows.result.rows)
                ids.add(UTF8Type.instance.compose(row.get(0)));
            PagingState next = rows.result.metadata.getPagingState();
            ByteBuffer total = rows.getCustomPayload() == null ? null : rows.getCustomPayload().get("total_hits");
            return new Object[]{ ids, next == null ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT)), total == null ? null : LongType.instance.compose(total) };
        });
    }

    private String cql(String condition, Object search, String end)
    {
        return "SELECT id, note FROM " + table + " WHERE " + condition + "expr(" + table.substring(KEYSPACE.length() + 1) + "_idx, '" + search + end + "')";
    }

    private void assertTotals(ConsistencyLevel consistency)
    {
        for (int coordinator = 1; coordinator <= NODES; coordinator++)
        {
            for (Object[] search : SEARCHES)
            {
                int matches = (int) search[1];
                Object[] found = search(coordinator, cql("", search[0], TOTAL) + " LIMIT 20", consistency, 100, null);
                assertThat(found[2]).as("%s at node %s", search[0], coordinator).isEqualTo((long) matches);
                assertThat((List<?>) found[0]).as("%s at node %s", search[0], coordinator).hasSize(Math.min(matches, 20))
                                              .isEqualTo(search(coordinator, cql("", search[0], "}") + " LIMIT 20", consistency, 100, null)[0]);
            }
        }
    }

    @Test
    public void testAllRanges()
    {
        createRows("n");
        assertTotals(ConsistencyLevel.ONE);
        assertTotals(ConsistencyLevel.LOCAL_ONE);
    }

    @Test
    public void testOnlyTheFirstPageHasTheTotal()
    {
        createRows("n");
        String cql = cql("", SEARCHES[1][0], TOTAL);
        Object[] first = search(1, cql, ConsistencyLevel.ONE, 30, null);
        assertThat(first[2]).isEqualTo(100L);
        Object[] second = search(2, cql, ConsistencyLevel.ONE, 30, (byte[]) first[1]);
        assertThat((List<Object>) second[0]).hasSize(30).doesNotContainAnyElementsOf((List<Object>) first[0]);
        assertThat(second[2]).isNull();
        assertThat(search(1, cql("", SEARCHES[1][0], "}"), ConsistencyLevel.ONE, 30, null)[2]).isNull();
    }

    /**
     * Others take the place of the node, for its hits with their number or after these for the rows by key.
     */
    @Test
    public void testNodeThatFails()
    {
        createRows("x".repeat(5000));
        for (boolean onlyOfRows : new boolean[]{ false, true })
        {
            SortedReadTester.failSortedReads(cluster, 2, true, onlyOfRows);
            for (int coordinator : new int[]{ 1, 3, 4 })
            {
                Object[] found = search(coordinator, cql("", SEARCHES[1][0], TOTAL) + " LIMIT 90", ConsistencyLevel.ONE, 100, null);
                assertThat(found[2]).isEqualTo(100L);
                assertThat((List<?>) found[0]).hasSize(90);
            }
            SortedReadTester.failSortedReads(cluster, 2, false);
        }
    }

    /**
     * The spare replica of some of the partitions gives their part of the number.
     */
    @Test
    public void testNamedPartitionsWithASilentNode()
    {
        createRows("n");
        cluster.schemaChange("ALTER TABLE " + table + " WITH speculative_retry = '100ms'");
        String name = table.substring(KEYSPACE.length() + 1);
        cluster.forEach(node -> node.runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).updateSpeculationThreshold()));
        String ids = IntStream.range(50, 150).mapToObj(i -> "'k" + i + '\'').collect(Collectors.joining(", "));
        String cql = cql("id IN (" + ids + ") AND ", SEARCHES[1][0], TOTAL) + " LIMIT 20";
        for (int silent : new int[]{ 0, 3 })
        {
            IMessageFilters.Filter filter = silent == 0 ? null : cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).from(silent).drop();
            for (int coordinator : new int[]{ 1, 2, 4 })
            {
                Object[] found = search(coordinator, cql, ConsistencyLevel.ONE, 100, null);
                assertThat(found[2]).as("coordinator %s, silent node %s", coordinator, silent).isEqualTo(50L);
                assertThat((List<?>) found[0]).hasSize(20);
            }
            if (filter != null)
                filter.off();
        }
    }

    @Test
    public void testOtherLevels()
    {
        createRows("n");
        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.TWO, ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ALL })
        {
            for (Object[] search : SEARCHES)
                assertThatThrownBy(() -> search(1, cql("", search[0], TOTAL) + " LIMIT 20", consistency, 100, null)).as("%s", consistency).hasMessageContaining("LOCAL_ONE");
        }
    }
}
