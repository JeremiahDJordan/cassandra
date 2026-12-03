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

package org.apache.cassandra.db;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Tests that {@link Mutation.MutationSerializer} gives the same bytes and size as serializing each partition update,
 * and which mutations keep their serialization.
 */
@RunWith(Parameterized.class)
public class MutationSerializerTest extends CQLTester
{
    private static final int VERSION = MessagingService.current_version;
    private static final long CACHEABLE_LIMIT = CassandraRelevantProperties.CACHEABLE_MUTATION_SIZE_LIMIT.getLong();

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object> parameters()
    {
        return Arrays.asList("trie", "trie_stage2", "skiplist");
    }

    private TableMetadata createTableWithMemtable(String createTable)
    {
        createTable(createTable + " WITH memtable = '" + memtable + "'");
        return currentTableMetadata();
    }

    @Test
    public void testSmallMutations() throws Exception
    {
        TableMetadata table = createTableWithMemtable("CREATE TABLE %s (k int, c int, s int static, v text, m map<int, text>, PRIMARY KEY (k, c))");
        TableMetadata other = createTableWithMemtable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");

        assertSerialization(rowMutation(table, 1, "v", "a"), "CachedSerialization");

        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table, 1);
        builder.row().add("s", 1);
        builder.row(1).add("m", ImmutableMap.of(1, "a", 2, "b"));
        builder.row(2).delete();
        builder.row(3).add("v", "c").delete("m");
        builder.addRangeTombstone().start(5).end(10);
        assertSerialization(builder.buildAsMutation(), "CachedSerialization");

        assertSerialization(PartitionUpdate.simpleBuilder(table, 1).delete().buildAsMutation(), "CachedSerialization");

        Mutation twoTables = Mutation.merge(ImmutableList.of(rowMutation(table, 1, "v", "a"),
                                                             rowMutation(other, 1, "v", "b")));
        assertSerialization(twoTables, "CachedSerialization");
    }

    @Test
    public void testLargeMutations() throws Exception
    {
        TableMetadata table = createTableWithMemtable("CREATE TABLE %s (k int, c text, v blob, PRIMARY KEY (k, c))");

        // data size over a quarter of the limit, serialized size under it
        Mutation medium = rowMutation(table, "a", "v", ByteBuffer.allocate((int) CACHEABLE_LIMIT / 2));
        assertSerialization(medium, "CachedSerialization");

        Mutation large = rowMutation(table, "a", "v", ByteBuffer.allocate((int) CACHEABLE_LIMIT + 1));
        assertSerialization(large, "SizeOnlyCacheableSerialization");

        // range tombstones are not part of the data size, so these are serialized once before the size is known
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table, 1);
        String bound = Strings.repeat("x", 30_000);
        int ranges = (int) (CACHEABLE_LIMIT / 60_000) + 1;
        for (int i = 0; i < ranges; i++)
            builder.addRangeTombstone().start(bound + i + 'a').end(bound + i + 'b');
        assertSerialization(builder.buildAsMutation(), "SizeOnlyCacheableSerialization");
    }

    private static Mutation rowMutation(TableMetadata table, Object clustering, String column, Object value)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table, 1);
        builder.row(clustering).add(column, value);
        return builder.buildAsMutation();
    }

    private static void assertSerialization(Mutation mutation, String expectedSerialization) throws Exception
    {
        byte[] expected = serializeUpdates(mutation);

        mutation.validateSize(VERSION, 0);
        assertEquals(expectedSerialization, serializationClass(mutation));
        assertEquals(expected.length, Mutation.serializer.serializedSize(mutation, VERSION));
        assertArrayEquals(expected, serialize(mutation));
        assertArrayEquals(expected, serialize(mutation));
        assertEquals(expectedSerialization, serializationClass(mutation));
    }

    private static byte[] serializeUpdates(Mutation mutation) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(mutation.getPartitionUpdates().size());
            for (PartitionUpdate update : mutation.getPartitionUpdates())
                PartitionUpdate.serializer.serialize(update, out, VERSION);
            return out.toByteArray();
        }
    }

    private static byte[] serialize(Mutation mutation) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, VERSION);
            return out.toByteArray();
        }
    }

    private static String serializationClass(Mutation mutation) throws ReflectiveOperationException
    {
        Field field = Mutation.class.getDeclaredField("cachedSerializations");
        field.setAccessible(true);
        int ordinal = MessagingService.getVersionOrdinal(MessagingService.serializationVersion(VERSION));
        Object serialization = ((Object[]) field.get(mutation))[ordinal];
        return serialization.getClass().getSimpleName();
    }
}
