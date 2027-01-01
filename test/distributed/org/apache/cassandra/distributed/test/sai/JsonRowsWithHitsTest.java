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
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

public class JsonRowsWithHitsTest extends SortedJsonQueryTester
{
    @Test
    public void testRowsOfSeveralSenders() throws Exception
    {
        try (Cluster cluster = Cluster.build(6).withTokenCount(16)
                                      .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                                  .set("dynamic_snitch", false)
                                                                  .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE)
                                                                  .set("hinted_handoff_enabled", false))
                                      .start())
        {
            init(cluster, 3);
            createTable(cluster, "NONE", "{'text_paths': 'title'}", JsonIndex.class.getName());
            // Fourteen rows need more than 64 KiB from the other nodes together.
            List<String> ids = cluster.get(1).callOnInstance(() -> {
                List<String> keys = new ArrayList<>();
                for (int i = 0; keys.size() < 20; i++)
                {
                    String key = "k" + i;
                    boolean local = StorageService.instance.getNaturalReplicasForToken(KEYSPACE, ByteBufferUtil.bytes(key))
                                                           .endpoints().contains(FBUtilities.getBroadcastAddressAndPort());
                    if (local == (keys.size() < 6))
                        keys.add(key);
                }
                return keys;
            });
            // Equal scores put the rows in token order.
            ids.sort(Comparator.comparing(id -> Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(id))));
            List<Row> expected = new ArrayList<>();
            for (String id : ids)
            {
                String doc = "{\"price\":" + expected.size() + ",\"title\":\"red\",\"text\":\"" + "x".repeat(5000) + "\"}";
                cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, id, doc);
                expected.add(new Row(id, doc, null));
            }

            AtomicInteger requests = new AtomicInteger();
            cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).messagesMatching(SAIUtil.sortedReads(cluster, true, (from, to, message) -> {
                requests.incrementAndGet();
                return false;
            })).drop();
            List<String> orders = List.of(BY_PRICE, "{\"query\":{\"match\":{\"title\":\"red\"}}}");
            List<Integer> counts = new ArrayList<>();
            for (String order : orders)
            {
                for (ConsistencyLevel level : List.of(ConsistencyLevel.ONE, ConsistencyLevel.QUORUM))
                {
                    assertThat(page(cluster, order, level)).isEqualTo(expected);
                    counts.add(requests.getAndSet(0));
                }
            }
            assertThat(counts).containsOnly(0);

            // The coordinator has the older row, at the same place in both orders.
            String id = (String) cluster.get(1).executeInternal("SELECT id FROM " + table)[0][0];
            cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).to(1).drop();
            cluster.coordinator(2).execute("UPDATE " + table + " SET note = 'new' WHERE id = ?", ConsistencyLevel.QUORUM, id);
            List<Row> updated = new ArrayList<>(expected);
            int position = ids.indexOf(id);
            updated.set(position, new Row(id, expected.get(position).doc, "new"));
            for (String order : orders)
            {
                assertThat(page(cluster, order, ConsistencyLevel.ONE)).isEqualTo(expected);
                assertThat(requests.getAndSet(0)).isZero();
                assertThat(page(cluster, order, ConsistencyLevel.QUORUM)).isEqualTo(updated);
                assertThat(requests.getAndSet(0)).isEqualTo(1);
            }
        }
    }

    private List<Row> page(Cluster cluster, String order, ConsistencyLevel consistency)
    {
        List<Row> rows = new ArrayList<>();
        for (Object[] row : cluster.coordinator(1).execute(query(order) + " LIMIT 20", consistency))
            rows.add(new Row((String) row[0], (String) row[1], (String) row[2]));
        return rows;
    }
}
