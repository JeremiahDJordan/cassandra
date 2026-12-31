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
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * JSON searches without an order on nodes with several token ranges.
 */
public class JsonIndexRangesTest extends SortedJsonQueryTester
{
    private static final int ROWS = 60;

    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        cluster = init(start(3, 4), 2);
    }

    @AfterClass
    public static void stopCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Override
    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    private List<String> found(int coordinator, String expression, ConsistencyLevel consistency, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        cluster.get(coordinator).coordinator().executeWithPaging(query(expression), consistency, pageSize).forEachRemaining(row -> ids.add((String) row[0]));
        return ids;
    }

    /**
     * The first ranges have no row that matches, as only one row does.
     */
    @Test
    public void testOneRequestForEachNode()
    {
        createTable(cluster, "NONE");
        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + i + "}')", ConsistencyLevel.ALL);

        Collection<String> requests = new ConcurrentLinkedQueue<>();
        cluster.filters().verbs(Verb.RANGE_REQ.id, Verb.MULTI_RANGE_REQ.id).from(1).messagesMatching((from, to, message) -> {
            requests.add(Verb.fromId(message.verb()) + " to " + to);
            return false;
        }).drop();
        for (int price = 0; price < ROWS; price += 7)
        {
            requests.clear();
            assertThat(found(1, "{\"filter\": {\"price\": " + price + "}}", ConsistencyLevel.ONE, 5000)).containsExactly("k" + price);
            assertThat(requests).doesNotHaveDuplicates().allMatch(request -> request.startsWith("MULTI_RANGE_REQ"));
        }
    }

    /**
     * Each write is missed by a replica, and no read repairs that.
     */
    @Test
    public void testReplicasThatDiffer()
    {
        createTable(cluster, "BLOCKING");
        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": 1}')", ConsistencyLevel.ALL);
        cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 2 * ROWS; i++)
        {
            // half of the rows don't match any more, and as many are new
            boolean isMatching = i >= ROWS || i % 2 == 0;
            if (isMatching)
                expected.add("k" + i);
            if (i >= ROWS || !isMatching)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES ('k" + i + "', '{\"price\": " + (isMatching ? 1 : 2) + "}')", ConsistencyLevel.ONE);
        }
        cluster.filters().reset();
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (int pageSize : new int[]{ 3, 5000 })
            {
                assertThat(found(coordinator, "{\"filter\": {\"price\": 1}}", ConsistencyLevel.QUORUM, pageSize))
                .as("node %s, pages of %s", coordinator, pageSize)
                .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }
}
