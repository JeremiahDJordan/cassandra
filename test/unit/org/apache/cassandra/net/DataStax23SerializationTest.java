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

package org.apache.cassandra.net;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataOutputBuffer;

import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_22;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_23;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What earlier 5.0 releases know is serialized on DS 23 as on DS 20, so they can read it after a downgrade.
 */
public class DataStax23SerializationTest extends CQLTester
{
    private static final int[] LATER_VERSIONS = { VERSION_DS_22, VERSION_DS_23 };

    @Test
    public void testWrites() throws IOException
    {
        for (String memtable : new String[]{ "skiplist", "trie" })
        {
            createTable("CREATE TABLE %s (k int, c int, s text static, v int, l list<int>, m map<text, int>, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + '\'');
            execute("INSERT INTO %s (k, s) VALUES (0, 'static')");
            execute("INSERT INTO %s (k, c, v, l, m) VALUES (0, 0, 1, [1, 2], {'a': 1})");
            execute("INSERT INTO %s (k, c, v) VALUES (0, 1, 1) USING TTL 10000");
            execute("UPDATE %s SET m['b'] = 2 WHERE k = 0 AND c = 2");
            execute("DELETE v, m['a'] FROM %s WHERE k = 0 AND c = 3");
            execute("DELETE FROM %s WHERE k = 0 AND c = 4");
            execute("DELETE FROM %s WHERE k = 0 AND c > 10 AND c < 20");
            execute("DELETE FROM %s USING TIMESTAMP 1 WHERE k = 0");

            byte[] expected = serialize(Mutation.serializer, new Mutation(partition()), VERSION_DS_20);
            for (int version : LATER_VERSIONS)
                assertThat(serialize(Mutation.serializer, new Mutation(partition()), version)).isEqualTo(expected);
        }
    }

    @Test
    public void testCounterWrites() throws IOException
    {
        createTable("CREATE TABLE %s (k int, c int, total counter, PRIMARY KEY (k, c))");
        byte[] expected = serialize(CounterMutation.serializer, counterMutation(), VERSION_DS_20);
        for (int version : LATER_VERSIONS)
            assertThat(serialize(CounterMutation.serializer, counterMutation(), version)).isEqualTo(expected);
    }

    @Test
    public void testReads() throws IOException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b text, v vector<float, 2>)");
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        createIndex("CREATE INDEX ON %s(b) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        for (String query : new String[]{ "SELECT * FROM %s WHERE k = 1",
                                          "SELECT * FROM %s WHERE a > 1 AND (a < 9 OR b : 'one')",
                                          "SELECT k FROM %s ORDER BY b BM25 OF 'one two' LIMIT 5",
                                          "SELECT k FROM %s WHERE a = 1 ORDER BY v ANN OF [1, 1] LIMIT 5 WITH ann_options = {'rerank_k': 10}",
                                          "SELECT k FROM %s ORDER BY a DESC LIMIT 5" })
        {
            Message<ReadCommand> message = Message.out(Verb.READ_REQ, parseReadCommand(query));
            byte[] expected = serialize(message, VERSION_DS_20);
            for (int version : LATER_VERSIONS)
                assertThat(serialize(message, version)).as(query).isEqualTo(expected);
        }
    }

    private PartitionUpdate partition()
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore()).build();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller);
             UnfilteredRowIterator partition = partitions.next())
        {
            return PartitionUpdate.fromIterator(partition, ColumnFilter.all(currentTableMetadata()));
        }
    }

    private CounterMutation counterMutation()
    {
        Mutation update = new RowUpdateBuilder(currentTableMetadata(), 1, 0)
                          .clustering(1)
                          .add("total", CounterContext.instance().createUpdate(1))
                          .build();
        return new CounterMutation(update, ConsistencyLevel.ONE);
    }

    private static <T> byte[] serialize(IVersionedSerializer<T> serializer, T value, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(value, out, version);
            assertThat(serializer.serializedSize(value, version)).isEqualTo(out.getLength());
            return out.toByteArray();
        }
    }

    private static byte[] serialize(Message<?> message, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(message, out, version);
            return out.toByteArray();
        }
    }
}
