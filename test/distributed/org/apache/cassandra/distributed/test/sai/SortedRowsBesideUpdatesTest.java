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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.json.JsonIndex;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sorts beside updates of the sorted column, which move rows within their page.
 */
public class SortedRowsBesideUpdatesTest extends JsonIndexTestBase
{
    private static final int ROWS = 60;
    private static final int ROWS_OF_PAGE = 10;
    private static final int SEARCHES = 150;

    @Test
    public void testAllRowsFound() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true);
             Cluster cluster = init(Cluster.build(3).withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)).start()))
        {
            search(cluster, "documents", "id int PRIMARY KEY, k int", "body");
            search(cluster, "clustered", "k int, id int, PRIMARY KEY (k, id)", "body");
            search(cluster, "rows", "id int PRIMARY KEY, k int", "");
        }
    }

    private static void write(Cluster cluster, String table, boolean isOfRows, int id, int n)
    {
        String cql = "INSERT INTO " + KEYSPACE + '.' + table + (isOfRows ? " (k, id, n, number) VALUES (1, ?, ?, ?)" : " (k, id, number, body) VALUES (1, ?, ?, ?)");
        cluster.coordinator(1 + id % 3).execute(cql, ConsistencyLevel.QUORUM, id, n, isOfRows ? (Object) n : "{\"n\": " + n + '}');
    }

    private static void search(Cluster cluster, String table, String keys, String column) throws Exception
    {
        boolean isOfRows = column.isEmpty();
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + table + " (n int, number int, body text, " + keys + ')');
        cluster.schemaChange("CREATE CUSTOM INDEX " + table + "_idx ON " + KEYSPACE + '.' + table + " (" + column + ") USING '" + JsonIndex.class.getName() + '\'');
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, table + "_idx");
        for (int id = 0; id < ROWS; id++)
            write(cluster, table, isOfRows, id, 10 * id);
        cluster.forEach(node -> node.flush(KEYSPACE));

        AtomicBoolean isOver = new AtomicBoolean();
        CompletableFuture<Void> writes = CompletableFuture.runAsync(() -> {
            Random random = new Random(7);
            while (!isOver.get())
            {
                int id = ROWS_OF_PAGE * random.nextInt(ROWS / ROWS_OF_PAGE) + 2 + random.nextInt(3);
                write(cluster, table, isOfRows, id, 10 * id + (random.nextBoolean() ? 35 : 0));
            }
        });
        try
        {
            List<Integer> expected = IntStream.range(0, ROWS).boxed().collect(Collectors.toList());
            for (int i = 0; i < SEARCHES; i++)
            {
                String sort = i % 2 == 0 ? "1" : "-1";
                int pageSize = i % 4 < 2 ? Integer.MAX_VALUE : ROWS_OF_PAGE;
                Iterator<Object[]> rows = SortedJsonQueryTester.searchRows(cluster.get(1 + i % 3), "SELECT id, number FROM " + KEYSPACE + '.' + table + " WHERE expr(" + table + "_idx, '{\"sort\": {\"n\": " + sort + "}}') LIMIT 100",
                                                                           ConsistencyLevel.QUORUM, pageSize);
                List<Integer> ids = new ArrayList<>();
                List<Integer> numbers = new ArrayList<>();
                rows.forEachRemaining(row -> {
                    ids.add((Integer) row[0]);
                    numbers.add((Integer) row[1]);
                });
                assertThat(ids).as("%s, search %s, %s", table, i, numbers).containsExactlyInAnyOrderElementsOf(expected);
                assertThat(numbers).as("%s, search %s", table, i).isSortedAccordingTo((left, right) -> sort.equals("1") ? left.compareTo(right) : right.compareTo(left));
            }
        }
        finally
        {
            isOver.set(true);
            writes.get(1, TimeUnit.MINUTES);
        }
    }
}
