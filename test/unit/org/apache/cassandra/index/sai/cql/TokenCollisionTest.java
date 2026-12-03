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
package org.apache.cassandra.index.sai.cql;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TokenCollisionTest extends SAITester
{
    private static final int KEYS_PER_TOKEN = 6;
    private static final int OTHER_KEYS = 30;
    private static final int SSTABLES = 3;
    private static final int PAGE_SIZE = 2;

    private List<DecoratedKey> keys;
    private List<DecoratedKey> collidingKeys;
    private String unindexed;
    private String indexed;

    @BeforeClass
    public static void setupCluster()
    {
        requireNetwork();
    }

    // Key stores with blocks of two keys, so the keys of a token span blocks
    @Before
    public void setBlockShifts()
    {
        CassandraRelevantProperties.SAI_SORTED_TERMS_PARTITION_BLOCK_SHIFT.setInt(1);
        CassandraRelevantProperties.SAI_SORTED_TERMS_CLUSTERING_BLOCK_SHIFT.setInt(1);
    }

    @After
    public void resetBlockShifts()
    {
        CassandraRelevantProperties.SAI_SORTED_TERMS_PARTITION_BLOCK_SHIFT.reset();
        CassandraRelevantProperties.SAI_SORTED_TERMS_CLUSTERING_BLOCK_SHIFT.reset();
    }

    @Test
    public void skinnyPartitionTest()
    {
        doSkinnyPartitionTest(10, 0);
    }

    @Test
    public void skinnyPartitionLastRowTest()
    {
        doSkinnyPartitionTest(49, 9);
    }

    private void doSkinnyPartitionTest(int v1Match, int v2Match)
    {
        createTable("CREATE TABLE %s (pk blob, v1 int, v2 int, PRIMARY KEY (pk))");
        createIndex("CREATE INDEX ON %s(v1) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v2) USING 'sai'");

        ByteBuffer prefix = ByteBufferUtil.bytes("key");
        int numRows = 100;
        int v1Count = 0;
        int v2Count = 0;
        List<Object[]> matchingPks = new ArrayList<>();
        for (int pkCount = 0; pkCount < numRows; pkCount++)
        {
            ByteBuffer pk = Util.generateMurmurCollision(prefix, (byte) (pkCount / 64), (byte) (pkCount % 64));
            if (v1Count == v1Match && v2Count == v2Match)
                matchingPks.add(row(pk, v1Count, v2Count));
            execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", pk, v1Count++, v2Count++);
            if (v1Count == 50)
                v1Count = 0;
            if (v2Count == 10)
                v2Count = 0;
        }
        assertEquals(2, matchingPks.size());
        flush();

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE v1=" + v1Match + " AND v2=" + v2Match), matchingPks.get(0), matchingPks.get(1));
    }

    @Test
    public void skinnyPartitionSkipToKeyInOtherSSTableTest()
    {
        createTable("CREATE TABLE %s (pk blob, v1 int, v2 int, PRIMARY KEY (pk))");
        createIndex("CREATE INDEX ON %s(v1) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v2) USING 'sai'");
        disableCompaction();

        List<DecoratedKey> colliding = collidingKeys("key", 2);
        List<DecoratedKey> before = new ArrayList<>();
        ByteBuffer after = null;
        for (int i = 0; before.size() < 2 || after == null; i++)
        {
            DecoratedKey key = Util.dk(ByteBufferUtil.bytes(i));
            if (key.getToken().compareTo(colliding.get(0).getToken()) < 0)
                before.add(key);
            else
                after = key.getKey();
        }
        before.sort(DecoratedKey::compareTo);

        // The first SSTable has the first key of the token between keys of other tokens, the second SSTable the last
        // key of the token, and the memtable a key before them all.
        execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", before.get(1).getKey(), 0, 1);
        execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", colliding.get(0).getKey(), 0, 1);
        execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", after, 0, 0);
        flush();
        execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", colliding.get(1).getKey(), 1, 1);
        flush();
        execute("INSERT INTO %s (pk, v1, v2) VALUES (?, ?, ?)", before.get(0).getKey(), 0, 1);

        assertRows(execute("SELECT pk FROM %s WHERE v1 = 1 AND v2 = 1"), row(colliding.get(1).getKey()));
    }

    @Test
    public void widePartitionTest()
    {
        doWidePartitionTest(100, 10, 0);
    }

    @Test
    public void widePartitionLastRowTest()
    {
        // Reduce the number of rows so the last row occurs at the first clustering value
        doWidePartitionTest(97, 46, 6);
    }

    private void doWidePartitionTest(int numRows, int v1Match, int v2Match)
    {
        createTable("CREATE TABLE %s (pk blob, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(v1) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v2) USING 'sai'");

        ByteBuffer prefix = ByteBufferUtil.bytes("key");
        int pkCount = 0;
        int ckCount = 0;
        int v1Count = 0;
        int v2Count = 0;
        List<Object[]> matchingRows = new ArrayList<>();
        for (int i = 0; i < numRows; i++)
        {
            ByteBuffer pk = Util.generateMurmurCollision(prefix, (byte) (pkCount / 64), (byte) (pkCount % 64));
            if (v1Count == v1Match && v2Count == v2Match)
                matchingRows.add(row(pk, ckCount, v1Count, v2Count));
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ckCount++, v1Count++, v2Count++);
            if (ckCount == 8)
            {
                ckCount = 0;
                pkCount++;
            }
            if (v1Count == 50)
                v1Count = 0;
            if (v2Count == 10)
                v2Count = 0;
        }
        assertEquals(2, matchingRows.size());
        flush();

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE v1=" + v1Match + " AND v2=" + v2Match), matchingRows.get(0), matchingRows.get(1));
    }

    @Test
    public void keyAfterLastRowTest() throws IOException
    {
        List<DecoratedKey> colliding = collidingKeys("key", 2);
        for (boolean wide : new boolean[]{ false, true })
        {
            createTable(wide ? "CREATE TABLE %s (pk blob, ck int, v int, PRIMARY KEY (pk, ck))"
                             : "CREATE TABLE %s (pk blob PRIMARY KEY, v int)");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            execute(wide ? "INSERT INTO %s (pk, ck, v) VALUES (?, 0, 0)" : "INSERT INTO %s (pk, v) VALUES (?, 0)", colliding.get(0).getKey());
            flush();

            SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
            IndexDescriptor indexDescriptor = IndexDescriptor.create(sstable);
            Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(0));
            try (PrimaryKeyMap.Factory factory = indexDescriptor.newPrimaryKeyMapFactory(sstable);
                 PrimaryKeyMap primaryKeyMap = factory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(0, primaryKeyMap.rowIdFromPrimaryKey(wide ? indexDescriptor.primaryKeyFactory.create(colliding.get(0), clustering)
                                                                        : indexDescriptor.primaryKeyFactory.create(colliding.get(0))));
                assertTrue(primaryKeyMap.rowIdFromPrimaryKey(wide ? indexDescriptor.primaryKeyFactory.create(colliding.get(1), clustering)
                                                                  : indexDescriptor.primaryKeyFactory.create(colliding.get(1))) < 0);
            }
        }
    }

    @Test
    public void widePartitionQueriesTest()
    {
        for (boolean spread : new boolean[]{ false, true })
        {
            createTables("CREATE TABLE %s (pk blob, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))", "s", "a", "b");
            load(spread, (i, key) -> {
                insert("INSERT INTO %s (pk, s) VALUES (?, ?)", key.getKey(), i % 2);
                for (int ck = 0; ck < 3; ck++)
                    insert("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)", key.getKey(), ck, (i + ck) % 5, (i * ck) % 2);
            });

            String select = "SELECT pk, ck, s, a, b FROM %s WHERE ";
            ByteBuffer secondKeyOfSecondToken = collidingKeys.get(KEYS_PER_TOKEN + 1).getKey();
            assertInLayouts(spread, () -> {
                assertQueries(select);
                assertQuery(select + "s = 1");
                assertQuery(select + "s = 0 AND a = 1");
                assertQuery(select + "s = 1 AND a = 2 AND b = 0");
                assertQuery(select + "token(pk) >= token(?) AND s = 0", secondKeyOfSecondToken);
            });
        }
    }

    @Test
    public void vectorQueriesTest()
    {
        for (boolean wide : new boolean[]{ false, true })
        {
            for (boolean spread : new boolean[]{ false, true })
            {
                createTable(wide ? "CREATE TABLE %s (pk blob, ck int, a int, v vector<float, 2>, PRIMARY KEY (pk, ck))"
                                 : "CREATE TABLE %s (pk blob PRIMARY KEY, ck int, a int, v vector<float, 2>)");
                createIndex("CREATE INDEX ON %s(a) USING 'sai'");
                createIndex("CREATE INDEX ON %s(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
                disableCompaction();
                createKeys();

                // rows in key order, which is also the order of their distance to [0, 0]
                int rowsPerKey = wide ? 2 : 1;
                List<Object[]> rows = new ArrayList<>();
                for (int i = 0; i < keys.size(); i++)
                    for (int ck = 0; ck < rowsPerKey; ck++)
                        rows.add(row(keys.get(i).getKey(), ck, i % 5));
                load(spread, (i, key) -> {
                    for (int ck = 0; ck < rowsPerKey; ck++)
                        execute("INSERT INTO %s (pk, ck, a, v) VALUES (?, ?, ?, ?)",
                                key.getKey(), ck, i % 5, vector(rowsPerKey * i + ck + 1f, 1f));
                });

                String select = "SELECT pk, ck, a FROM %s WHERE ";
                assertInLayouts(spread, () -> {
                    for (int a = 0; a < 3; a++)
                    {
                        Integer value = a;
                        List<Object[]> matching = rows.stream().filter(r -> r[2].equals(value)).collect(Collectors.toList());
                        assertVectorQuery(select + "a = ? ORDER BY v ANN OF [0, 0] LIMIT 3", matching.subList(0, 3), a);
                        assertVectorQuery(select + "a = ? ORDER BY v ANN OF [0, 0] LIMIT 100", matching, a);
                    }

                    for (int k = 0; k < collidingKeys.size(); k += KEYS_PER_TOKEN)
                    {
                        DecoratedKey key = collidingKeys.get(k);
                        Token token = key.getToken();
                        List<Object[]> upToToken = new ArrayList<>();
                        List<Object[]> beforeToken = new ArrayList<>();
                        for (int r = 0; r < rows.size(); r++)
                        {
                            int cmp = keys.get(r / rowsPerKey).getToken().compareTo(token);
                            if (cmp <= 0)
                                upToToken.add(rows.get(r));
                            if (cmp < 0)
                                beforeToken.add(rows.get(r));
                        }
                        assertVectorQuery(select + "token(pk) <= token(?) ORDER BY v ANN OF [0, 0] LIMIT 1", upToToken.subList(0, 1), key.getKey());
                        assertVectorQuery(select + "token(pk) <= token(?) ORDER BY v ANN OF [0, 0] LIMIT 100", upToToken, key.getKey());
                        assertVectorQuery(select + "token(pk) < token(?) ORDER BY v ANN OF [0, 0] LIMIT 100", beforeToken, key.getKey());
                        assertVectorQuery(select + "token(pk) <= ? ORDER BY v ANN OF [0, 0] LIMIT 100", beforeToken, token.getLongValue() - 1);
                    }

                    for (DecoratedKey key : collidingKeys)
                    {
                        List<Object[]> inPartition = rows.stream().filter(r -> r[0].equals(key.getKey())).collect(Collectors.toList());
                        assertVectorQuery(select + "pk = ? ORDER BY v ANN OF [0, 0] LIMIT 100", inPartition, key.getKey());
                    }
                });
            }
        }
    }

    private void createTables(String createTable, String... indexedColumns)
    {
        unindexed = createTable(createTable);
        indexed = createTable(createTable);
        for (String column : indexedColumns)
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        disableCompaction();
        createKeys();
    }

    // Three groups of keys sharing a token, and keys of other tokens
    private void createKeys()
    {
        collidingKeys = new ArrayList<>();
        for (int group = 0; group < 3; group++)
            collidingKeys.addAll(collidingKeys("group" + group, KEYS_PER_TOKEN));
        collidingKeys.sort(DecoratedKey::compareTo);

        keys = new ArrayList<>(collidingKeys);
        for (int i = 0; i < OTHER_KEYS; i++)
            keys.add(Util.dk(ByteBufferUtil.bytes(i)));
        keys.sort(DecoratedKey::compareTo);
    }

    private static List<DecoratedKey> collidingKeys(String prefix, int count)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (int i = 0; i < count; i++)
            keys.add(Util.dk(Util.generateMurmurCollision(ByteBufferUtil.bytes(prefix), (byte) i)));
        keys.sort(DecoratedKey::compareTo);
        return keys;
    }

    // Spread: SSTABLES SSTables, each with two keys of each group of keys sharing a token, and the other keys of the
    // group missing before, between or after them.
    private void load(boolean spread, BiConsumer<Integer, DecoratedKey> insertPartition)
    {
        for (int sstable = 0; sstable < (spread ? SSTABLES : 1); sstable++)
        {
            for (int i = 0; i < keys.size(); i++)
                if (!spread || i % SSTABLES == sstable)
                    insertPartition.accept(i, keys.get(i));
            if (spread)
                flush();
        }
    }

    private void insert(String query, Object... values)
    {
        execute(query.replace("%s", KEYSPACE + '.' + unindexed), values);
        execute(query.replace("%s", KEYSPACE + '.' + indexed), values);
    }

    private void assertInLayouts(boolean spread, Runnable assertions)
    {
        assertions.run();
        if (spread)
            compact();
        else
            flush();
        assertions.run();
    }

    private void assertQueries(String select)
    {
        assertQuery(select + "a = 0");
        assertQuery(select + "b = 1");
        assertQuery(select + "a = 0 AND b = 1");
        assertQuery(select + "a = 1 AND b = 0");
        assertQuery(select + "a >= 1 AND b = 1");
        for (int k = 0; k < collidingKeys.size(); k += KEYS_PER_TOKEN)
        {
            ByteBuffer key = collidingKeys.get(k).getKey();
            assertQuery(select + "token(pk) >= token(?) AND a = 1", key);
            assertQuery(select + "token(pk) = token(?) AND b = 0", key);
            assertQuery(select + "token(pk) <= token(?) AND a = 0 AND b = 0", key);
            assertQuery(select + "token(pk) > token(?) AND a = 2 AND b = 1", key);
            assertQuery(select + "token(pk) < token(?) AND a = 1 AND b = 1", key);
        }
        for (DecoratedKey key : collidingKeys)
        {
            assertQuery(select + "pk = ? AND a = 0", key.getKey());
            assertQuery(select + "pk = ? AND a = 1 AND b = 0", key.getKey());
        }
    }

    // Compares the query on the indexed table with the same query filtering the unindexed table
    private void assertQuery(String query, Object... values)
    {
        String onIndexed = query.replace("%s", KEYSPACE + '.' + indexed);
        try
        {
            Object[][] expected = getRows(execute(query.replace("%s", KEYSPACE + '.' + unindexed) + " ALLOW FILTERING", values));

            assertRows(execute(onIndexed, values), expected);
            assertRowsNet(executeNet(onIndexed, values), expected);
            assertRowsNet(executeNetWithPaging(onIndexed, PAGE_SIZE, values), expected);
            for (int limit : new int[]{ 1, 3 })
                assertRows(execute(onIndexed + " LIMIT " + limit, values), Arrays.copyOf(expected, Math.min(limit, expected.length)));
        }
        catch (AssertionError | RuntimeException e)
        {
            throw new AssertionError(onIndexed + " on " + getCurrentColumnFamilyStore().getLiveSSTables().size() + " SSTables", e);
        }
    }

    private void assertVectorQuery(String query, List<Object[]> expected, Object... values)
    {
        try
        {
            assertRows(execute(query, values), expected.toArray(new Object[0][]));
        }
        catch (AssertionError | RuntimeException e)
        {
            throw new AssertionError(formatQuery(query) + " on " + getCurrentColumnFamilyStore().getLiveSSTables().size() + " SSTables", e);
        }
    }
}
