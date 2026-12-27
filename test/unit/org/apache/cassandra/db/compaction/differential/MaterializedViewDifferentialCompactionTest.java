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



import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.btree.BTree;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Differential coverage for MATERIALIZED VIEW tables. The cursor path compacts a view unless it enforces
 * strict liveness, i.e. unless its primary key has a base column that is not in the base's primary key.
 * <p>
 * Shadowable row deletions are deprecated since 4.0 (CASSANDRA-11500) and nothing produces new
 * ones, but old view data still carries them. {@link #shadowableRowDeletion} constructs them
 * directly.
 */
public class MaterializedViewDifferentialCompactionTest extends DifferentialCompactionTester
{

    @BeforeClass
    public static void startup()
    {
        requireNetwork();
    }

    @Test
    public void materializedViewTable() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT pk, ck, v1 FROM %s " +
                                 "WHERE pk IS NOT NULL AND ck IS NOT NULL " +
                                 "PRIMARY KEY (ck, pk)");
        ColumnFamilyStore viewCfs = getColumnFamilyStore(KEYSPACE, view);
        viewCfs.disableAutoCompaction();

        for (long pk = 0; pk < 6; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ck, pk * 100 + ck, "x" + ck);
        flush(KEYSPACE, view);

        // updates and base-row deletes (view row tombstones)
        for (long pk = 0; pk < 6; pk += 2)
        {
            execute("UPDATE %s SET v1 = ? WHERE pk = ? AND ck = ?", pk * 100 + 77, pk, 0L);
            execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, 1L);
        }
        flush(KEYSPACE, view);

        // a second wave over deleted rows: tombstones meeting tombstones
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s SET v1 = ? WHERE pk = ? AND ck = ?", 999L, 2L, 1L);
        flush(KEYSPACE, view);

        assertCursorMatchesIteratorAcrossGenerations(viewCfs);
    }

    /**
     * MV + TTL: the view-generated row liveness must track the base row's TTL. This interaction has
     * produced bugs (CASSANDRA-21152).
     */
    @Test
    public void materializedViewWithTTL() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT pk, ck, v1 FROM %s " +
                                 "WHERE pk IS NOT NULL AND ck IS NOT NULL " +
                                 "PRIMARY KEY (ck, pk)");
        ColumnFamilyStore viewCfs = getColumnFamilyStore(KEYSPACE, view);
        viewCfs.disableAutoCompaction();

        long writeTimeSec = FBUtilities.nowInSeconds();

        // short-TTL rows: base row AND its view row will have expired by fixedNow below
        for (long pk = 0; pk < 6; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 1", pk, ck, pk * 100 + ck, "x" + ck);
        flush(KEYSPACE, view);

        // long-TTL rows: still alive at fixedNow, exercises live-TTL view rows alongside dead ones
        for (long pk = 10; pk < 16; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 86400", pk, ck, pk * 100 + ck, "y" + ck);
        flush(KEYSPACE, view);

        // a long-TTL cell on a row whose own short TTL expires
        for (long pk = 0; pk < 6; pk += 2)
            execute("UPDATE %s USING TTL 86400 SET v1 = ? WHERE pk = ? AND ck = ?", pk * 100 + 77, pk, 0L);
        flush(KEYSPACE, view);

        long fixedNow = writeTimeSec + 3; // past the short TTLs' expiry; long TTLs still alive
        assertCursorMatchesIteratorAcrossGenerations(viewCfs, () -> fixedNow);
    }

    /**
     * A shadowable row deletion that the merged primary-key liveness SHADOWS. The compaction merge
     * ({@link Row.Merger#merge}) clears such a deletion to LIVE before it becomes the row's active
     * deletion. The row therefore keeps its liveness AND the cells the deletion would otherwise have
     * shadowed, and the output carries no row deletion and no {@code HAS_SHADOWABLE_DELETION}
     * extension flag.
     * <p>
     * The three pieces are in three sstables on purpose. A shadowable deletion never meets a
     * superseding liveness inside one memtable: {@code BTreeRow.Builder.build} applies
     * {@code isShadowedBy} itself, and {@code addRowDeletion}/{@code addPrimaryKeyLivenessInfo}
     * drop shadowed data outright. The compaction merge is the only place the two can meet.
     * <p>
     * The deletion's LOCAL deletion time is {@code nowInSeconds()} rather than a small constant so
     * it sits above {@code gcBefore} and is not purgeable — a purgeable deletion is cleared by the
     * purger on both paths, and the scenario would pass while covering nothing.
     */
    @Test
    public void shadowableRowDeletionShadowedByRowLiveness() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v2 text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        writeRows(cfs, 1L, shadowableRowDeletion(1L, 100L, FBUtilities.nowInSeconds()));

        // a cell the deletion would drop: its timestamp is below the deletion's
        execute("UPDATE %s USING TIMESTAMP 50 SET v2 = 'keepme' WHERE pk = 1 AND ck = 1");
        flush();

        // the primary-key liveness that shadows the deletion (200 > 100)
        execute("INSERT INTO %s (pk, ck) VALUES (1, 1) USING TIMESTAMP 200");
        flush();

        assertEquals("the three pieces must meet in the compaction merge, not in a memtable",
                     3, cfs.getLiveSSTables().size());

        CapturedOutput out = assertCursorMatchesIterator(cfs);
        // Trie sstables hold shadowable deletions as regular ones.
        if (comparesTries())
            return;
        String json = allJson(out);
        // nothing else in this scenario writes a deletion, so any marked_deleted is the shadowed one
        assertFalse("the shadowed row deletion survived into the output: " + json,
                    json.contains("\"marked_deleted\""));
        assertEquals("the cell the shadowed deletion would have dropped is missing: " + json,
                     1, countOccurrences(json, cellValue("keepme")));
    }

    /**
     * Shadowable row deletions predate CASSANDRA-11500 and nothing since produces new ones, but
     * old data can still carry the flag on either a static or a non-static row. A non-static row
     * carries it at any position in the partition, not only as the partition's first unfiltered, so
     * the reader's flag dispatch must read extended flags at every position. Not constructible
     * through CQL — {@code Row.Deletion.shadowable(...)} has to be called directly.
     */
    @Test
    public void shadowableRowDeletion() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, s1 bigint static, v1 bigint, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        // static row, shadowable deletion: the partition's first unfiltered
        // regular row, shadowable deletion, NOT first in the partition (ck=1, between two live rows)
        writeRows(cfs, 1L,
                  shadowableRowDeletion(Clustering.STATIC_CLUSTERING, 100L, 1000L),
                  liveRow(0L), shadowableRowDeletion(1L, 200L, 1000L), liveRow(2L));

        // second generation: a live write to the same static row, postdating the shadowable
        // deletion — the merge must keep both in the output across sstables, not copy a single
        // source through
        execute("INSERT INTO %s (pk, ck, s1, v1) VALUES (1, 0, 5, 99)");
        flush();

        assertCursorMatchesIterator(cfs);
    }

    /** Writes the rows straight to an sstable, as a trie memtable stores a shadowable deletion as a regular one. */
    private static void writeRows(ColumnFamilyStore cfs, long pk, Row... rows)
    {
        DecoratedKey key = cfs.decorateKey(LongType.instance.decompose(pk));
        new DirectSSTableWriter(cfs).partition(key, DeletionTime.LIVE, new RangeTombstone[0], rows).write();
    }

    private static Row liveRow(long ck)
    {
        return BTreeRow.noCellLiveRow(Clustering.make(ByteBufferUtil.bytes(ck)), LivenessInfo.create(1000L, 0));
    }

    private static Row shadowableRowDeletion(long ck, long timestamp, long localDeletionTime)
    {
        return shadowableRowDeletion(Clustering.make(ByteBufferUtil.bytes(ck)), timestamp, localDeletionTime);
    }

    private static Row shadowableRowDeletion(Clustering<?> clustering, long timestamp, long localDeletionTime)
    {
        return BTreeRow.create(clustering, LivenessInfo.EMPTY,
                               Row.Deletion.shadowable(DeletionTime.build(timestamp, localDeletionTime)), BTree.empty());
    }
}
