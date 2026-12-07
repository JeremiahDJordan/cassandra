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
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Metrics that a node registers at startup rather than at their first use.
 */
public class StartupMetricsTest extends TestBaseImpl
{
    private static final String COMPRESSION_RATE = "org.apache.cassandra.metrics.AdaptiveCompression.CompressionRate_";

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

    private static long sum(Map<String, Long> counts)
    {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }
}
