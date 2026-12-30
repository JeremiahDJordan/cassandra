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

package org.apache.cassandra.db.compaction.differential;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The scenarios of {@link MaterializedViewDifferentialCompactionTest} with trie sstables, and ones of views with strict
 * liveness, which are always compacted by the iterators.
 */
public class TrieMaterializedViewDifferentialCompactionTest extends MaterializedViewDifferentialCompactionTest
{
    @Before
    public void selectFormat()
    {
        selectSSTableFormat(TrieTableFormat.NAME);
    }

    @After
    public void restoreFormat()
    {
        restoreSelectedFormat();
    }

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    private ColumnFamilyStore createStrictView() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, v3 text, PRIMARY KEY (pk, ck))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE pk IS NOT NULL AND ck IS NOT NULL AND v1 IS NOT NULL " +
                                 "PRIMARY KEY (v1, pk, ck)");
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, view);
        cfs.disableAutoCompaction();
        assertTrue(cfs.metadata().enforceStrictLiveness());
        return cfs;
    }

    /** Writes a row to the view alone, as its maintenance writes none without a liveness. */
    private static void writeViewRow(ColumnFamilyStore cfs, long ck, LivenessInfo liveness, DeletionTime deletion, Cell<?>... cells)
    {
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(Clustering.make(LongType.instance.decompose(0L), LongType.instance.decompose(ck)));
        row.addPrimaryKeyLivenessInfo(liveness);
        row.addRowDeletion(Row.Deletion.regular(deletion));
        for (Cell<?> cell : cells)
            row.addCell(cell);
        new Mutation(PartitionUpdate.singleRowUpdate(cfs.metadata(), cfs.decorateKey(LongType.instance.decompose(5L)), row.build())).apply();
    }

    private static Cell<?> cell(ColumnFamilyStore cfs, String column, String value)
    {
        return BufferCell.live(cfs.metadata().getColumn(ByteBufferUtil.bytes(column)), 200, ByteBufferUtil.bytes(value));
    }

    /** A row without a liveness can be a part of one that has it in another sstable. */
    @Test
    public void strictLivenessKeepsARowWithNoDeletionAtNow() throws Exception
    {
        ColumnFamilyStore cfs = createStrictView();
        writeViewRow(cfs, 1, LivenessInfo.EMPTY, DeletionTime.LIVE, cell(cfs, "v2", "in one"));
        writeViewRow(cfs, 2, LivenessInfo.EMPTY, DeletionTime.LIVE, cell(cfs, "v2", "in the first"));
        flush(KEYSPACE, cfs.name);
        writeViewRow(cfs, 2, LivenessInfo.EMPTY, DeletionTime.LIVE, cell(cfs, "v3", "in the second"));
        flush(KEYSPACE, cfs.name);

        String json = allJson(assertCursorMatchesIterator(cfs));
        for (String value : new String[]{ "in one", "in the first", "in the second" })
            assertEquals(json, 1, countOccurrences(json, cellValue(value)));
    }

    /** The live cells of a row go with its liveness when that is purged, but not with its deletion. */
    @Test
    public void strictLivenessDropsARowThePurgerEmptied() throws Exception
    {
        ColumnFamilyStore cfs = createStrictView();
        long expiration = FBUtilities.nowInSeconds();
        writeViewRow(cfs, 1, LivenessInfo.withExpirationTime(100, 1, expiration), DeletionTime.LIVE, cell(cfs, "v2", "expired"));
        writeViewRow(cfs, 2, LivenessInfo.EMPTY, DeletionTime.build(100, expiration), cell(cfs, "v2", "deleted"));
        flush(KEYSPACE, cfs.name);
        writeViewRow(cfs, 3, LivenessInfo.EMPTY, DeletionTime.LIVE, cell(cfs, "v2", "untouched"));
        flush(KEYSPACE, cfs.name);

        String json = allJson(assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), taskWithFixedNow(expiration + 60), expiration + 1));
        assertEquals(json, 0, countOccurrences(json, cellValue("expired")));
        assertEquals(json, 1, countOccurrences(json, cellValue("deleted")));
        assertEquals(json, 1, countOccurrences(json, cellValue("untouched")));
    }
}
