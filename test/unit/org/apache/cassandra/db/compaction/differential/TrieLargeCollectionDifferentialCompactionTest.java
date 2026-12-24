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

package org.apache.cassandra.db.compaction.differential;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/**
 * Compacts large multi-cell collections.
 *
 * The other complex-column tests in this suite use small collections. A small collection fits the
 * reader's 32-byte path buffer, the compactor's 4KB copy buffer, and one 16KB compression block.
 * The sizes here pass all three limits.
 */
public class TrieLargeCollectionDifferentialCompactionTest extends TrieDifferentialCompactionTester
{
    private static final int MAP_ELEMENTS = 1200;
    private static final int STATIC_ELEMENTS = 300;
    private static final String KEY_PADDING = "k".repeat(110);

    /** The sizes of some of the collections here are on both sides of this limit. */
    private static final int PACKED_SIZE = 4096;
    private WithProperties packedSize;

    @Before
    public void setPackedSize()
    {
        packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, PACKED_SIZE);
    }

    @After
    public void restorePackedSize()
    {
        packedSize.close();
    }

    private static String key(int i)
    {
        return KEY_PADDING + '_' + i;
    }

    private static Map<String, String> bigMap(int elements, int salt)
    {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < elements; i++)
            m.put(key(i), "v" + salt + '_' + i);
        return m;
    }

    @Test
    public void largeCollectionsAcrossSSTables() throws Exception
    {
        String udt = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk bigint, ck bigint, m map<text, text>, l list<text>, s set<text>, " +
                    "fu frozen<" + udt + ">, fs frozen<set<int>>, v text, " +
                    "sm map<text, text> static, PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = 864000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        // sstable 1 holds the large collections. The empty set element gives a cell path of zero
        // length. The 80KB map value crosses the copy buffer and the compression block.
        List<String> bigList = new ArrayList<>();
        for (int i = 0; i < 400; i++)
            bigList.add("elem" + i);
        for (long ck : new long[]{ 0, 1, 4, 5 })
        {
            Map<String, String> m = bigMap(MAP_ELEMENTS, (int) ck);
            m.put("", "empty-key");
            m.put("huge", "H".repeat(80 * 1024));
            m.put("zero", "");
            execute("INSERT INTO %s (pk, ck, m, l, s, fu, fs, v) VALUES (?, ?, ?, ?, ?, {a: ?, b: ?}, ?, ?)",
                    0L, ck, m, bigList, set("", "one", "two"), (int) ck, "f" + ck, set(1, 2, 3), "v" + ck);
        }
        execute("UPDATE %s SET sm = ? WHERE pk = ?", bigMap(STATIC_ELEMENTS, 9), 0L);
        execute("INSERT INTO %s (pk, ck, m, v) VALUES (?, ?, ?, ?)", 1L, 0L, bigMap(200, 7), "doomed");
        flush();

        // sstable 2 mixes live and deleted elements into the collections of pk=0. The list
        // prepend sorts before the elements of sstable 1. The append sorts after them. The merge
        // therefore takes cells from both sstables in turn. List cell paths are timeuuids, which
        // sort by time, not by bytes.
        for (int i = 0; i < MAP_ELEMENTS; i += 30)
            execute("DELETE m[?] FROM %s WHERE pk = ? AND ck = ?", key(i), 0L, 0L);
        for (int i = 15; i < MAP_ELEMENTS; i += 90)
            execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", key(i), "overwritten" + i, 0L, 0L);
        execute("UPDATE %s SET l = ? + l WHERE pk = ? AND ck = ?", list("pre0", "pre1", "pre2"), 0L, 0L);
        execute("UPDATE %s SET l = l + ? WHERE pk = ? AND ck = ?", list("post0", "post1"), 0L, 0L);
        for (int i = 0; i < STATIC_ELEMENTS; i += 40)
            execute("DELETE sm[?] FROM %s WHERE pk = ?", key(i), 0L);
        execute("UPDATE %s SET sm[?] = ? WHERE pk = ?", key(5), "static-overwrite", 0L);
        flush();

        // sstable 3 holds the large tombstones. The map overwrite of ck=1 gives one complex
        // deletion that shadows about 1200 cells from sstable 1. The empty set assignment gives
        // a complex deletion with no cells.
        execute("UPDATE %s SET m = ? WHERE pk = ? AND ck = ?", map("survivor", "yes"), 0L, 1L);
        execute("UPDATE %s SET s = {} WHERE pk = ? AND ck = ?", 0L, 4L);
        execute("DELETE FROM %s WHERE pk = ? AND ck >= ?", 0L, 5L);
        execute("DELETE FROM %s WHERE pk = ?", 1L);
        flush();

        assertTrieMatchesBtiAcrossGenerations(cfs);
    }

    /**
     * Collections and user types of which the trie format writes some with all elements in one payload and some with
     * each on its own, merged with each other in every combination.
     */
    @Test
    public void collectionsAroundThePackedSize() throws Exception
    {
        String udt = createType("CREATE TYPE %s (a int, b text, c bigint)");
        createTable("CREATE TABLE %s (pk int, ck int, m map<text, text>, i map<int, int>, s set<bigint>, l list<text>, u " + udt + ", v text, " +
                    "sm map<int, text> static, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC) AND gc_grace_seconds = 864000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        int[] sizes = { 1, 12, 90, 400 };
        for (int older = 0; older < sizes.length; older++)
        {
            for (int newer = 0; newer < sizes.length; newer++)
                writeCollections(older, newer, sizes[older], 0, 1000);
        }
        execute("UPDATE %s USING TIMESTAMP 1000 SET sm = sm + ? WHERE pk = 0", textMap(sizes[2], 0));
        execute("DELETE FROM %s USING TIMESTAMP 900 WHERE pk = 0 AND ck = 1");
        flush();

        for (int older = 0; older < sizes.length; older++)
        {
            for (int newer = 0; newer < sizes.length; newer++)
                writeCollections(older, newer, sizes[newer], sizes[newer] / 2, 2000);
        }
        execute("UPDATE %s USING TIMESTAMP 2000 AND TTL 100000 SET sm = sm + ? WHERE pk = 0", textMap(3, 7));
        flush();

        for (int pk = 0; pk < sizes.length; pk++)
        {
            // some deletions of elements are older than the ones they are for
            execute("DELETE m['k3'], m['k5'], m['other'], i[1], i[7], s[2], u.b FROM %s USING TIMESTAMP 3000 WHERE pk = ? AND ck = 0", pk);
            execute("DELETE m['k3'], i[1], s[2] FROM %s USING TIMESTAMP 1500 WHERE pk = ? AND ck = 1", pk);
            execute("UPDATE %s USING TIMESTAMP 3000 SET m = {'k1': 'new', '': ''}, i = {}, s = {5} WHERE pk = ? AND ck = 2", pk);
            execute("DELETE FROM %s USING TIMESTAMP 1500 WHERE pk = ? AND ck = 3", pk);
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'later') USING TIMESTAMP 4000", pk);
        }
        execute("DELETE FROM %s USING TIMESTAMP 1500 WHERE pk = 1 AND ck >= 1");
        execute("DELETE FROM %s USING TIMESTAMP 1500 WHERE pk = 2");
        execute("DELETE sm[1] FROM %s USING TIMESTAMP 3000 WHERE pk = 0");
        flush();

        assertTrieMatchesBtiAcrossGenerations(cfs);
    }

    /** Elements that expire in rows that do not and the other way round, null and empty values, and a column dropped in between. */
    @Test
    public void expiringElementsAroundThePackedSize() throws Exception
    {
        String udt = createType("CREATE TYPE %s (a int, b text, c bigint)");
        createTable("CREATE TABLE %s (pk int, ck int, gone map<int, text>, m map<int, text>, s set<text>, l list<text>, u " + udt + ", v text, " +
                    "sm map<int, text> static, PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = 500");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        int[] sizes = { 0, 1, 36, 400 };
        for (int sstable = 0; sstable < 2; sstable++)
        {
            long timestamp = 1000 * (sstable + 1);
            for (int ck = 0; ck < 48; ck++)
            {
                int size = sizes[(sstable == 0 ? ck / 3 : ck / 12) % 4];
                Map<Integer, String> m = new LinkedHashMap<>();
                Set<String> s = new LinkedHashSet<>();
                List<String> l = new ArrayList<>();
                for (int i = 0; i < size; i++)
                {
                    int key = sstable * size / 2 + i;
                    m.put(key, key % 5 == 0 ? "" : "value " + key + " of " + sstable);
                    s.add(key == 0 ? "" : "element " + key);
                    l.add(i % 5 == 0 ? "" : sstable + " item " + i);
                }
                boolean isExpiring = ck % 3 == (sstable == 0 ? 1 : 0);
                String using = " USING TIMESTAMP " + timestamp + (isExpiring ? " AND TTL " + (ck % 2 == 0 ? 1000 : 100000) : "") + " ";
                if (sstable == 1 && ck % 2 == 0)
                    execute("UPDATE %s" + using + "SET m = m + ?, s = s + ?, l = l + ?, u.a = ?, u.b = ? WHERE pk = ? AND ck = ?", m, s, l, ck, null, ck % 2, ck);
                else if (ck % 3 == 2)
                    execute("UPDATE %s" + using + "SET m = ?, s = ?, l = ?, u = {a: ?, b: ''}, v = ? WHERE pk = ? AND ck = ?", m, s, l, ck, ck % 4 == 0 ? null : "v", ck % 2, ck);
                else
                    execute("INSERT INTO %s (pk, ck, m, s, l, u, v) VALUES (?, ?, ?, ?, ?, {a: null, b: ?}, null)" + using, ck % 2, ck, m, s, l, "b" + ck);
                execute("UPDATE %s" + using + "SET sm = sm + ? WHERE pk = ?", textMap(sizes[ck % 4], ck), ck % 2);
                if (sstable == 0)
                    execute("UPDATE %s USING TIMESTAMP ? SET gone = ? WHERE pk = ? AND ck = ?", timestamp, m, ck % 2, ck);
            }
            flush();
            if (sstable == 0)
            {
                alterTable("ALTER TABLE %s DROP gone");
                alterTable("ALTER TABLE %s ADD gone map<int, text>");
            }
        }
        execute("UPDATE %s SET gone = gone + {1 : 'back'} WHERE pk = 1 AND ck = 47");
        for (int ck = 0; ck < 48; ck += 5)
            execute("DELETE m[1], m[700], s[''], u.b FROM %s USING TIMESTAMP 3000 WHERE pk = ? AND ck = ?", ck % 2, ck);
        flush();

        assertTrieMatchesBtiAcrossGenerations(cfs);
        // some are expired, and then old enough to be purged
        for (int seconds : new int[]{ 1200, 2000, 200000 })
        {
            long later = FBUtilities.nowInSeconds() + seconds;
            assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), taskWithFixedNow(later), cfs.gcBefore(later));
        }
    }

    /** Deletions of whole collections, which the trie format has at the nodes of the columns. */
    @Test
    public void deletedCollectionsAroundThePackedSize() throws Exception
    {
        for (int gcGraceSeconds : new int[]{ 864000, 0 })
        {
            createTable("CREATE TABLE %s (pk int, ck int, m map<int, text>, s set<text>, l list<int>, v text, sm map<int, text> static, " +
                        "PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = " + gcGraceSeconds);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();

            int[] sizes = { 0, 2, 40, 600 };
            for (int pk = 0; pk < 5; pk++)
            {
                for (int ck = 0; ck < 16; ck++)
                    overwriteCollections(pk, ck, sizes[ck / 4], 1000);
                execute("UPDATE %s USING TIMESTAMP 1000 SET sm = ? WHERE pk = ?", textMap(sizes[pk % 4], 0), pk);
            }
            // rows that only have deletions, and one whose collections are older than its deletion
            execute("UPDATE %s USING TIMESTAMP 1000 SET m = {}, l = [] WHERE pk = 0 AND ck = 20");
            execute("UPDATE %s USING TIMESTAMP 1000 SET s = {}, m[1] = null WHERE pk = 0 AND ck = 21");
            execute("DELETE m FROM %s USING TIMESTAMP 1000 WHERE pk = 7 AND ck = 0");
            execute("DELETE FROM %s USING TIMESTAMP 3000 WHERE pk = 0 AND ck = 5");
            flush();

            for (int pk = 0; pk < 5; pk++)
            {
                for (int ck = 0; ck < 16; ck++)
                    overwriteCollections(pk, ck, sizes[ck % 4], pk == 4 ? 500 : 2000);
                execute("UPDATE %s USING TIMESTAMP 2000 SET sm = ? WHERE pk = ?", textMap(sizes[3 - pk % 4], 5), pk);
            }
            execute("UPDATE %s USING TIMESTAMP 2000 SET v = 'live' WHERE pk = 0 AND ck = 20");
            execute("INSERT INTO %s (pk, ck, m) VALUES (0, 21, {1: 'new'}) USING TIMESTAMP 2000");
            execute("DELETE FROM %s USING TIMESTAMP 1500 WHERE pk = 1 AND ck > 3 AND ck < 12");
            flush();

            // elements added to and deleted from what the deletions left
            for (int ck = 0; ck < 16; ck++)
            {
                execute("UPDATE %s USING TIMESTAMP 1998 SET m[1] = 'deleted', m[700] = 'deleted' WHERE pk = 0 AND ck = ?", ck);
                execute("UPDATE %s USING TIMESTAMP 3000 SET m[1] = 'newer', s = s - {'e0', 'e7'} WHERE pk = 1 AND ck = ?", ck);
                execute("DELETE m, s FROM %s USING TIMESTAMP 2500 WHERE pk = 2 AND ck = ?", ck);
            }
            execute("DELETE FROM %s USING TIMESTAMP 1999 WHERE pk = 3");
            flush();

            assertTrieMatchesBtiAcrossGenerations(cfs);
        }
    }

    /** A deletion of a collection that can be purged takes the older ones of the collection and its elements with it. */
    @Test
    public void olderDeletionsThanPurgedOnesOfCollections() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, text>, v text, PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = 100");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        // rows without live content, whose deletions are not with cells of a collection
        for (int ck = 0; ck < 4; ck++)
            execute("DELETE m FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck = ?", ck % 2, ck);
        flush();
        for (int ck = 0; ck < 4; ck++)
            execute("INSERT INTO %s (pk, ck, m, v) VALUES (?, ?, ?, 'v') USING TIMESTAMP 2000", ck % 2, ck, textMap(ck < 2 ? 3 : 0, 0));
        flush();
        execute("DELETE m[1], m[9] FROM %s USING TIMESTAMP 1500 WHERE pk = 0 AND ck = 0");
        execute("UPDATE %s USING TIMESTAMP 1500 SET m = m + ? WHERE pk = 1 AND ck = 1", textMap(700, 100));
        flush();
        // the later ones are not old enough to be purged by the first compaction
        assertTrieMatchesBtiAcrossGenerations(cfs);
        long later = FBUtilities.nowInSeconds() + 1000;
        assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), taskWithFixedNow(later), cfs.gcBefore(later));
    }

    /** Of deletions with the same timestamp, the one with the later local deletion time stays. */
    @Test
    public void deletionsWithEqualTimestamps() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, text>, v text, PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = 864000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        String[] deletions = { "DELETE m FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck = 0",
                               "DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck = 0",
                               "DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck < 5",
                               "DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = ?",
                               "DELETE m[1] FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck = 0",
                               "DELETE v FROM %s USING TIMESTAMP 1000 WHERE pk = ? AND ck = 0" };
        String live = "INSERT INTO %s (pk, ck, v) VALUES (?, 0, 'live') USING TIMESTAMP ?";
        for (int first = 0; first < deletions.length; first++)
        {
            for (int second = 0; second < deletions.length; second++)
            {
                int pk = first * deletions.length + second;
                // with cells of the row that the deletions leave or delete, or none
                for (long timestamp = 999; timestamp <= 1001; timestamp++)
                {
                    execute(live, (int) (100 * (timestamp - 998) + pk), timestamp);
                    execute(deletions[first], (int) (100 * (timestamp - 998) + pk));
                }
                execute(deletions[first], pk);
            }
        }
        flush();
        // local deletion times are in seconds
        Uninterruptibles.sleepUninterruptibly(1100, TimeUnit.MILLISECONDS);
        long gcBefore = FBUtilities.nowInSeconds();
        for (int first = 0; first < deletions.length; first++)
        {
            for (int second = 0; second < deletions.length; second++)
            {
                int pk = first * deletions.length + second;
                for (long timestamp = 999; timestamp <= 1001; timestamp++)
                {
                    if (first % 2 == 0)
                        execute(live, (int) (100 * (timestamp - 998) + pk), timestamp);
                    execute(deletions[second], (int) (100 * (timestamp - 998) + pk));
                }
                execute(deletions[second], pk);
            }
        }
        flush();
        // the deletions of the first sstable can be purged, but not the ones that they cover
        assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), DEFAULT_TASK, gcBefore);
        assertTrieMatchesBtiAcrossGenerations(cfs);
    }

    private void overwriteCollections(int pk, int ck, int size, long timestamp)
    {
        Set<String> s = new LinkedHashSet<>();
        List<Integer> l = new ArrayList<>();
        for (int i = 0; i < size; i++)
        {
            s.add("e" + i);
            l.add(i);
        }
        if (ck % 3 == 0)
            execute("UPDATE %s USING TIMESTAMP ? SET m = ?, s = ?, l = ? WHERE pk = ? AND ck = ?", timestamp, textMap(size, 0), s, l, pk, ck);
        else
            execute("INSERT INTO %s (pk, ck, m, s, l, v) VALUES (?, ?, ?, ?, ?, 'v') USING TIMESTAMP ?", pk, ck, textMap(size, 0), s, l, timestamp);
    }

    private void writeCollections(int pk, int ck, int size, int from, long timestamp)
    {
        Map<String, String> m = new LinkedHashMap<>();
        Set<Long> s = new LinkedHashSet<>();
        List<String> l = new ArrayList<>();
        for (int i = from; i < from + size; i++)
        {
            m.put("k" + i, i % 5 == 0 ? "" : "value " + i + " at " + timestamp);
            s.add((long) i * (i % 2 == 0 ? 1 : -1));
            l.add("element " + i);
        }
        String ttl = ck == 1 ? " AND TTL 200000" : "";
        execute("UPDATE %s USING TIMESTAMP ?" + ttl + " SET m = m + ?, i = i + ?, s = s + ?, l = l + ?, u = {a: ?, b: ?} WHERE pk = ? AND ck = ?",
                timestamp, m, intMap(size, from), s, l, from, size % 2 == 0 ? null : "b" + from, pk, ck);
        if (ck % 2 == 0)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 'row') USING TIMESTAMP ?", pk, ck, timestamp);
    }

    private static Map<Integer, String> textMap(int size, int from)
    {
        Map<Integer, String> m = new LinkedHashMap<>();
        for (int i = from; i < from + size; i++)
            m.put(i, "static " + i);
        return m;
    }

    private static Map<Integer, Integer> intMap(int size, int from)
    {
        Map<Integer, Integer> m = new LinkedHashMap<>();
        for (int i = from; i < from + size; i++)
            m.put(i, i);
        return m;
    }

    /**
     * Rows that lose all of their live data and get some again. What is deleted of their collections is in the deletion branch
     * of a trie sstable while they have none, and otherwise with the collections that are not large.
     */
    @Test
    public void deletionsOfCollectionsInRowsWithAndWithoutLiveData() throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<text, text>, s set<bigint>, v text, sm map<int, text> static, " +
                    "PRIMARY KEY (pk, ck)) WITH gc_grace_seconds = 864000");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        // what is written to a row, in this order: each digit of the clustering in base 4 is for one round
        int[] sizes = { 3, 400 };
        for (int round = 0, divisor = 1; round < 4; round++, divisor *= 4)
        {
            long timestamp = 1000L * (round + 1);
            for (int pk = 0; pk < sizes.length; pk++)
            {
                for (int ck = 0; ck < 256; ck++)
                {
                    switch (ck / divisor % 4)
                    {
                        case 1:
                            execute("DELETE m FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                            break;
                        case 2:
                            execute("UPDATE %s USING TIMESTAMP ? SET m = m - ?, s = s - ? WHERE pk = ? AND ck = ?", timestamp,
                                    set(ck < 128 ? "k0" : "k1", "k2"), set(1L, 2L), pk, ck);
                            break;
                        case 3:
                            Map<String, String> m = new LinkedHashMap<>();
                            for (int i = 0; i < (ck % 16 == 0 ? sizes[pk] : 2); i++)
                                m.put("k" + i, "value " + i + " at " + timestamp);
                            execute("UPDATE %s USING TIMESTAMP ? SET m = m + ?, s = s + {1, 3} WHERE pk = ? AND ck = ?", timestamp, m, pk, ck);
                            if (ck % 5 == 0)
                                execute("UPDATE %s USING TIMESTAMP ? SET v = 'v' WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                            break;
                    }
                }
                if (round % 2 == 0)
                    execute("UPDATE %s USING TIMESTAMP ? SET sm = sm - ? WHERE pk = ?", timestamp, set(1, round), pk);
                else
                    execute("UPDATE %s USING TIMESTAMP ? SET sm = ? WHERE pk = ?", timestamp, textMap(2, round), pk);
            }
            flush();
            assertTrieMatchesBtiAcrossGenerations(cfs);
        }
    }

    /** Fewer and more deletions of elements than the trie merger records. */
    @Test
    public void deletedElementsWrittenAgain() throws Exception
    {
        selectSSTableFormat(TrieTableFormat.NAME);
        try
        {
            for (int elements : new int[]{ 30, 70_000 })
                compactDeletedElementsWrittenAgain(elements);
        }
        finally
        {
            restoreSelectedFormat();
        }
    }

    private void compactDeletedElementsWrittenAgain(int elements) throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        ColumnMetadata m = cfs.metadata().getColumn(ByteBufferUtil.bytes("m"));
        long now = FBUtilities.nowInSeconds();

        // every combination of a deletion that is purged or not and an element that is written again or not
        Cell<?>[] deletions = new Cell<?>[elements];
        List<Cell<?>> written = new ArrayList<>();
        for (int i = 0; i < elements; i++)
        {
            deletions[i] = DirectSSTableWriter.elementTombstone(m, 1, i % 3 == 0 ? now - 100 : now, i);
            if (i % 5 != 0)
                written.add(DirectSSTableWriter.liveElement(m, 2, i, i));
        }
        new DirectSSTableWriter(cfs).partition(0, DirectSSTableWriter.row(0, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                                          DirectSSTableWriter.complex(m, DeletionTime.LIVE, deletions)))
                                    .write();
        // this moves the deletions of the elements from the live content of the trie to its deletions
        commitCompaction(cfs, cfs.getLiveSSTables(), 0, () -> now);
        new DirectSSTableWriter(cfs).partition(0, DirectSSTableWriter.row(0, LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                                          DirectSSTableWriter.complex(m, DeletionTime.LIVE, written.toArray(new Cell<?>[0]))))
                                    .write();
        CapturedOutput output = assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), taskWithFixedNow(now), now - 50);
        int kept = 0;
        for (int i = 0; i < elements; i++)
            kept += i % 5 == 0 && i % 3 != 0 ? 1 : 0;
        assertEquals(kept, countOccurrences(allJson(output), CELL_TOMBSTONE));
    }
}
