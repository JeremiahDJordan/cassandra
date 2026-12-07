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

package org.apache.cassandra.distributed.test.metrics;

import java.io.IOException;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLICA_RESPONSE_SIZE_METRICS_ENABLED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Metrics that a node registers at startup rather than at their first use.
 */
public class StartupMetricsTest extends TestBaseImpl
{
    private static final String COMPRESSION_RATE = "org.apache.cassandra.metrics.AdaptiveCompression.CompressionRate_";
    private static final String TOTAL_BYTES_RECEIVED = "org.apache.cassandra.metrics.ReplicaResponseSize.TotalBytesReceived";

    @Test
    public void testAdaptiveCompressionMetrics() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(1).withConfig(config -> config.set("flush_compression", "table")).start()))
        {
            IInvokableInstance node = cluster.get(1);
            Map<String, Long> before = node.metrics().getCounters(name -> name.startsWith(COMPRESSION_RATE));
            assertEquals(Set.of(COMPRESSION_RATE + "FAST_COMPRESSION", COMPRESSION_RATE + "GENERAL"), before.keySet());

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int) WITH compression = {'class': 'AdaptiveCompressor'}"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ConsistencyLevel.ONE);
            node.flush(KEYSPACE);

            Map<String, Long> after = node.metrics().getCounters(name -> name.startsWith(COMPRESSION_RATE));
            assertTrue(sum(after) > sum(before));
        }
    }

    @Test
    public void testReplicaResponseSizeMetrics() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            IInvokableInstance node = cluster.get(1);
            assertTrue(node.metrics().getNames().contains(TOTAL_BYTES_RECEIVED));
            long before = node.metrics().getCounter(TOTAL_BYTES_RECEIVED);

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.tbl WHERE pk = 1"), ConsistencyLevel.ALL);

            assertTrue(node.metrics().getCounter(TOTAL_BYTES_RECEIVED) > before);
        }
    }

    @Test
    public void testDisabledReplicaResponseSizeMetrics() throws IOException
    {
        try (WithProperties properties = new WithProperties().set(REPLICA_RESPONSE_SIZE_METRICS_ENABLED, false);
             Cluster cluster = init(builder().withNodes(1).start()))
        {
            assertTrue(cluster.get(1).metrics().getNames().contains(TOTAL_BYTES_RECEIVED));
        }
    }

    private static long sum(Map<String, Long> counts)
    {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }
}
