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

package org.apache.cassandra.distributed.test;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.io.compress.IDictionaryCompressor.TRAINING_MAX_DICTIONARY_SIZE_PARAMETER_NAME;
import static org.apache.cassandra.io.compress.IDictionaryCompressor.TRAINING_MAX_TOTAL_SAMPLE_SIZE_PARAMETER_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Repair of a table compressed with a Zstd dictionary, which the sstables streamed to the other replica use.
 */
public class DictionaryCompressionStreamingTest extends TestBaseImpl
{
    private static final String DATA = "The quick brown fox jumps over the lazy dog. This text repeats for better compression. ";
    // within one of the two local ranges, as subrange repair requires
    private static final long RANGE_END = Long.MAX_VALUE / 2;

    @Test
    public void testEntireSSTables() throws Exception
    {
        testRepair(true, false);
    }

    @Test
    public void testFullRangeByPartitions() throws Exception
    {
        testRepair(false, false);
    }

    @Test
    public void testSubrange() throws Exception
    {
        testRepair(true, true);
    }

    private static void testRepair(boolean streamEntireSSTables, boolean subrange) throws Exception
    {
        // dictionary compression is refused before the metadata service is initialized, as in HCD_2, the test default
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("storage_compatibility_mode", "NONE")
                                                                       .set("flush_compression", "table")
                                                                       .set("stream_entire_sstables", streamEntireSSTables))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text) " +
                                              "WITH compression = {'class': 'ZstdDictionaryCompressor', 'chunk_length_in_kb': 4}"));
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance receiver = cluster.get(2);
            insert(sender, 0, 1000);
            sender.runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                cfs.compressionDictionaryManager().train(true, Map.of(TRAINING_MAX_DICTIONARY_SIZE_PARAMETER_NAME, "10KiB",
                                                                      TRAINING_MAX_TOTAL_SAMPLE_SIZE_PARAMETER_NAME, "128KiB"));
                await().atMost(1, TimeUnit.MINUTES).until(() -> cfs.compressionDictionaryManager().getCurrent() != null);
            });
            insert(sender, 1000, 2000);

            if (subrange)
                sender.nodetoolResult("repair", "--full", "-st", "0", "-et", String.valueOf(RANGE_END), KEYSPACE, "tbl").asserts().success();
            else
                sender.nodetoolResult("repair", "--full", KEYSPACE, "tbl").asserts().success();

            String where = subrange ? " WHERE token(pk) > 0 AND token(pk) <= " + RANGE_END : "";
            Object[][] expected = sender.executeInternal(withKeyspace("SELECT count(*) FROM %s.tbl" + where));
            assertThat((long) expected[0][0]).isGreaterThan(0);
            assertThat(receiver.executeInternal(withKeyspace("SELECT count(*) FROM %s.tbl" + where))[0][0]).isEqualTo(expected[0][0]);
        }
    }

    private static void insert(IInvokableInstance node, int from, int to)
    {
        for (int i = from; i < to; i++)
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, DATA + i);
        node.flush(KEYSPACE);
    }
}
