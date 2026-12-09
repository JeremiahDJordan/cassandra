/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.Epoch;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;

public class FrozenUDTTest extends TestBaseImpl
{
    private static List<Mutation> decoded;

    @Test
    public void testAddAndUDTField() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            for (int i = 0; i < 10; i++)
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(i) + ", ? )", ConsistencyLevel.ALL, i, i);

            for (int i = 0; i < 10; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));

            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");

            for (int i = 5; i < 15; i++)
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(i) + ", ? )", ConsistencyLevel.ALL, i, i);
            cluster.forEach(i -> i.flush(KEYSPACE));

            for (int i = 5; i < 15; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));
        }
    }

    @Test
    public void testEmptyValue() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"\"}'), 1)", ConsistencyLevel.ALL);
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"a\"}'), 2)", ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));

            Runnable check = () -> {
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\"}')", ConsistencyLevel.ALL),
                           row(1));
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"a\"}')", ConsistencyLevel.ALL),
                           row(2));
            };

            check.run();
            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");
            check.run();

            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\",\"bar\":\"\"}')", ConsistencyLevel.ALL));
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"\",\"bar\":\"\"}'), 3)", ConsistencyLevel.ALL);
            check.run();
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\",\"bar\":\"\"}')", ConsistencyLevel.ALL),
                       row(3));
        }
    }

    @Test
    public void testUpgradeSStables() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1) + ", ? )", ConsistencyLevel.ALL, 1, 1);
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(1), ConsistencyLevel.ALL, 1), row(1));
            cluster.forEach(i -> i.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(1), ConsistencyLevel.ALL, 1), row(1));

            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(2) + ", ? )", ConsistencyLevel.ALL, 2, 2);
            cluster.forEach(i -> i.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(2), ConsistencyLevel.ALL, 2), row(2));

            cluster.forEach(i -> i.runOnInstance(() -> {
                try
                {
                    StorageService.instance.upgradeSSTables(KEYSPACE, false, "x");
                }
                catch (IOException | ExecutionException | InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
            }));

            cluster.forEach(i -> i.forceCompact(KEYSPACE, "x"));

            for (int i = 1; i < 3; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));
        }
    }

    @Test
    public void testDivergentSchemas() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(2)))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.filters().verbs(Verb.TCM_REPLICATION.id).drop().on();
            cluster.coordinator(1).execute("alter type " + KEYSPACE + ".a add bar text", ConsistencyLevel.QUORUM);
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1, 1) + ", ? )", ConsistencyLevel.ALL,
                                           1, 1);
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1, 2) + ", ? )", ConsistencyLevel.ALL,
                                           2, 2);
            cluster.get(2).flush(KEYSPACE);
        }
    }

    /**
     * Writes from the later version of the type that a replica decodes while it is behind, and applies once it has
     * caught up, are merged, read, flushed and scrubbed with the version it caught up to.
     */
    @Test
    public void testWritesDecodedBeforeCatchUp() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, u frozen<a>, i int, primary key (id, ck))");
            cluster.schemaChange("create table " + KEYSPACE + ".z (id int, ck frozen<a>, i int, primary key (id, ck))");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);
            Epoch epoch = ClusterUtils.getCurrentEpoch(cluster.get(1));

            List<byte[]> writes = cluster.get(1).callOnInstance(() -> {
                TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, "x");
                UserType type = (UserType) table.getColumn(bytes("u")).type;
                List<byte[]> serialized = new ArrayList<>();
                for (int i = 1; i <= 2; i++)
                {
                    ByteBuffer value = type.pack(bytes("1"), bytes(String.valueOf(i)));
                    PartitionUpdate.SimpleBuilder update = PartitionUpdate.simpleBuilder(table, 1);
                    update.row(value).add("u", value).add("i", i);
                    serialized.add(serialize(new Mutation(update.build())));
                }
                TableMetadata deletes = Schema.instance.getTableMetadata(KEYSPACE, "z");
                PartitionUpdate.SimpleBuilder row = PartitionUpdate.simpleBuilder(deletes, 1);
                row.row(type.pack(bytes("1"), bytes("1"))).add("i", 1);
                serialized.add(serialize(new Mutation(row.build())));
                PartitionUpdate.SimpleBuilder delete = PartitionUpdate.simpleBuilder(deletes, 1);
                delete.addRangeTombstone().start(type.pack(bytes("1"), bytes("1"))).end(type.pack(bytes("1"), bytes("2")));
                serialized.add(serialize(new Mutation(delete.build())));
                return serialized;
            });
            cluster.get(2).runOnInstance(() -> decoded = writes.stream().map(FrozenUDTTest::deserialize).collect(Collectors.toList()));
            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.waitForCMSToQuiesce(cluster, epoch, true);
            cluster.get(2).runOnInstance(() -> {
                decoded.get(1).apply();
                decoded.get(0).apply();
                decoded.get(0).apply();
                decoded.get(2).apply();
                decoded.get(3).apply();
            });

            assertReadsAfterCatchUp(cluster);
            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).nodetoolResult("scrub", KEYSPACE, "x").asserts().success();
            assertReadsAfterCatchUp(cluster);
        }
    }

    private void assertReadsAfterCatchUp(Cluster cluster)
    {
        assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1"), row(1), row(2));
        assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1 and ck = " + json(1, 1)), row(1));
        assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1 and ck = " + json(1, 2)), row(2));
        assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".z where id = 1"));
    }

    private static byte[] serialize(Mutation mutation)
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, MessagingService.current_version);
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static Mutation deserialize(byte[] bytes)
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return Mutation.serializer.deserialize(in, MessagingService.current_version);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private String json(int i)
    {
        return String.format("system.from_json('{\"foo\":\"%d\"}')", i);
    }

    private String json(int i, int j)
    {
        return String.format("system.from_json('{\"foo\":\"%d\", \"bar\":\"%d\"}')", i, j);
    }
}
