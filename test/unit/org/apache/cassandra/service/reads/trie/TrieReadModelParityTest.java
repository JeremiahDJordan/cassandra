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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadRequest.ResponseUse;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

/// Randomized model-parity test comparing [TrieLocalReadExecutor] results (across forward and reverse clustering
/// orders, slices, point lookups, limits, column projections, flushes, compactions, and deletions) against an
/// in-memory reference model.
public class TrieReadModelParityTest extends CQLTester
{
    private static final int PKS = 10;
    private static final int CKS = 32;
    private static final int KEYS = 30;
    private static final int STEPS_PER_SEED = 350;

    private static WithProperties properties;
    private SSTableFormat<?, ?> savedFormat;

    /// What a read selects of the columns.
    private enum Projection
    {
        ALL,
        SIMPLE_COLUMNS,
        LAST_SIMPLE_COLUMN,
        ELEMENTS,
        SLICE,
        USER_TYPE;

        /// The indexes in a row of the model.
        List<Integer> columns()
        {
            switch (this)
            {
                case ALL:
                    return List.of(A, B, M, U);
                case SIMPLE_COLUMNS:
                    return List.of(A);
                case LAST_SIMPLE_COLUMN:
                    return List.of(B);
                case USER_TYPE:
                    return List.of(U);
                default:
                    return List.of(M);
            }
        }

        boolean hasStatic()
        {
            return this == ALL || this == SIMPLE_COLUMNS || this == ELEMENTS;
        }

        boolean hasKey(int key, int lo, int hi)
        {
            return this == ELEMENTS ? key == lo || key == hi : this != SLICE || (key >= lo && key <= hi);
        }

        ColumnFilter filter(TableMetadata meta, int lo, int hi)
        {
            if (this == ALL)
                return ColumnFilter.all(meta);
            ColumnFilter.Builder builder = ColumnFilter.allRegularColumnsBuilder(meta, false);
            if (hasStatic())
                builder.add(column(meta, "s"));
            if (this == ELEMENTS)
                return builder.select(column(meta, "m"), key(lo)).select(column(meta, "m"), key(hi)).build();
            if (this == SLICE)
                return builder.slice(column(meta, "m"), key(lo), key(hi)).build();
            return builder.add(column(meta, COLUMNS[columns().get(0)])).build();
        }

        private static CellPath key(int key)
        {
            return CellPath.create(Int32Type.instance.decompose(key));
        }
    }

    // The columns in a row of the model, and whether it has a liveness.
    private static final int A = 0;
    private static final int B = 1;
    private static final int M = 2;
    private static final int U = 3;
    private static final int LIVENESS = 4;
    private static final String[] COLUMNS = { "a", "b", "m", "u" };

    private static ColumnMetadata column(TableMetadata meta, String name)
    {
        return meta.getColumn(ByteBufferUtil.bytes(name));
    }

    private static final class Part
    {
        String s;
        final TreeMap<Integer, Object[]> rows = new TreeMap<>();

        Object[] row(int ck)
        {
            return rows.computeIfAbsent(ck, k -> new Object[LIVENESS + 1]);
        }

        @SuppressWarnings("unchecked")
        TreeMap<Integer, Object> collection(int ck, int column)
        {
            Object[] row = row(ck);
            if (row[column] == null)
                row[column] = new TreeMap<Integer, Object>();
            return (TreeMap<Integer, Object>) row[column];
        }

        /// To be called after something in a row is deleted, which is no longer there if that was all it had.
        void afterDeletion(int ck)
        {
            Object[] row = rows.get(ck);
            if (row == null)
                return;
            for (int column : new int[]{ M, U })
            {
                if (row[column] != null && ((Map<?, ?>) row[column]).isEmpty())
                    row[column] = null;
            }
            for (Object value : row)
            {
                if (value != null)
                    return;
            }
            rows.remove(ck);
        }
    }

    @BeforeClass
    public static void setUpClass()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                              StorageCompatibilityMode.NONE.name());
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void restoreCompatMode()
    {
        if (properties != null)
            properties.close();
    }

    @Before
    public void saveConfig()
    {
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
    }

    @After
    public void restoreConfig()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
    }

    @Test
    public void testRandomizedModelParityOnTrieFormatCompressed() throws Throwable
    {
        SSTableFormat<?, ?> trieFormat = DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME);
        DatabaseDescriptor.setSelectedSSTableFormat(trieFormat);
        runParity("compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", new long[]{ 1L, 42L, 1337L });
    }

    @Test
    public void testRandomizedModelParityOnTrieFormatUncompressed() throws Throwable
    {
        SSTableFormat<?, ?> trieFormat = DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME);
        DatabaseDescriptor.setSelectedSSTableFormat(trieFormat);
        runParity("compression = {'enabled': false}", new long[]{ 7L, 99L });
    }

    @Test
    public void testRandomizedModelParityWithSmallLimitOfPackedCells() throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
        try (WithProperties limit = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 60))
        {
            runParity("compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", new long[]{ 3L, 1234L, 777L });
        }
    }

    @Test
    public void testRandomizedModelParityOnBtiFormat() throws Throwable
    {
        SSTableFormat<?, ?> btiFormat = DatabaseDescriptor.getSSTableFormats().get(BtiFormat.NAME);
        DatabaseDescriptor.setSelectedSSTableFormat(btiFormat);
        runParity("compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}", new long[]{ 17L, 2026L });
    }

    private void runParity(String compressionOpt, long[] seeds) throws Throwable
    {
        for (long seed : seeds)
        {
            String type = createType("CREATE TYPE %s (f0 int, f1 int, f2 int)");
            createTable("CREATE TABLE %s (pk int, ck int, s text static, a text, b bigint, m map<int, text>, u " + type + ", PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND " + compressionOpt);
            disableCompaction();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TableMetadata meta = cfs.metadata();

            Random r = new Random(seed);
            TreeMap<Integer, Part> model = new TreeMap<>();
            long ts = 1_000_000L;

            for (int step = 0; step < STEPS_PER_SEED; step++)
            {
                int op = r.nextInt(100);
                if (op < 42)
                {
                    int pk = r.nextInt(PKS);
                    Part p = model.computeIfAbsent(pk, k -> new Part());
                    for (int n = 1 + r.nextInt(6); n > 0; n--)
                    {
                        int ck = r.nextInt(CKS);
                        ts++;
                        int kind = r.nextInt(17);
                        String ttl = r.nextInt(4) == 0 ? " AND TTL " + (100_000 + r.nextInt(5)) : "";
                        if (kind < 3)
                        {
                            String v = r.nextInt(12) == 0 ? "" : "a" + r.nextInt(500);
                            long b = r.nextInt(5) == 0 ? r.nextLong() : r.nextInt(100);
                            execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP " + ts + ttl, pk, ck, v, b);
                            Object[] row = p.row(ck);
                            row[A] = v;
                            row[B] = b;
                            row[LIVENESS] = Boolean.TRUE;
                        }
                        else if (kind == 3)
                        {
                            String v = "s" + r.nextInt(100);
                            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP " + ts + ttl, pk, v);
                            p.s = v;
                        }
                        else if (kind == 4)
                        {
                            int k = r.nextInt(KEYS);
                            String v = "m" + r.nextInt(100);
                            execute("UPDATE %s USING TIMESTAMP " + ts + ttl + " SET m[?] = ? WHERE pk = ? AND ck = ?", k, v, pk, ck);
                            p.collection(ck, M).put(k, v);
                        }
                        else if (kind == 5)
                        {
                            execute("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck = ?", pk, ck);
                            p.rows.remove(ck);
                        }
                        else if (kind == 6)
                        {
                            int to = ck + r.nextInt(8);
                            execute("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck >= ? AND ck <= ?", pk, ck, to);
                            p.rows.subMap(ck, true, to, true).clear();
                        }
                        else if (kind == 7)
                        {
                            execute("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck > ?", pk, ck);
                            p.rows.tailMap(ck, false).clear();
                        }
                        else if (kind == 8)
                        {
                            execute("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck < ?", pk, ck);
                            p.rows.headMap(ck, false).clear();
                        }
                        else if (kind == 9)
                        {
                            execute("DELETE a FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck = ?", pk, ck);
                            Object[] row = p.rows.get(ck);
                            if (row != null)
                                row[A] = null;
                            p.afterDeletion(ck);
                        }
                        else if (kind == 10)
                        {
                            execute("DELETE m FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck = ?", pk, ck);
                            Object[] row = p.rows.get(ck);
                            if (row != null)
                                row[M] = null;
                            p.afterDeletion(ck);
                        }
                        else if (kind == 11 || kind == 12)
                        {
                            // a whole map, on both sides of the size limit of packed cells
                            TreeMap<Integer, Object> m = new TreeMap<>();
                            for (int size = 1 + r.nextInt(KEYS); size > 0; size--)
                                m.put(r.nextInt(KEYS), "m" + r.nextInt(100));
                            boolean isAdded = kind == 11;
                            execute("UPDATE %s USING TIMESTAMP " + ts + ttl + " SET m = " + (isAdded ? "m + " : "") + "? WHERE pk = ? AND ck = ?", m, pk, ck);
                            if (!isAdded)
                                p.collection(ck, M).clear();
                            p.collection(ck, M).putAll(m);
                        }
                        else if (kind == 13)
                        {
                            int k = r.nextInt(KEYS);
                            execute("DELETE m[?] FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck = ?", k, pk, ck);
                            if (p.rows.containsKey(ck))
                                p.collection(ck, M).remove(k);
                            p.afterDeletion(ck);
                        }
                        else if (kind == 14 || kind == 15)
                        {
                            int field = r.nextInt(3);
                            Integer v = kind == 14 ? r.nextInt(100) : null;
                            execute("UPDATE %s USING TIMESTAMP " + ts + (v != null ? ttl : "") + " SET u.f" + field + " = ? WHERE pk = ? AND ck = ?", v, pk, ck);
                            if (v != null)
                                p.collection(ck, U).put(field, v);
                            else if (p.rows.containsKey(ck))
                                p.collection(ck, U).remove(field);
                            p.afterDeletion(ck);
                        }
                        else
                        {
                            execute("DELETE FROM %s USING TIMESTAMP " + ts + " WHERE pk = ?", pk);
                            p.rows.clear();
                            p.s = null;
                        }
                    }
                    if (p.rows.isEmpty() && p.s == null)
                        model.remove(pk);
                }
                else if (op < 52)
                {
                    if (r.nextInt(4) > 0)
                        flush();
                    else
                        compact();
                }
                else
                {
                    int pk = r.nextInt(PKS);
                    int lo = r.nextInt(CKS);
                    int hi = lo + r.nextInt(CKS);
                    int limit = 1 + r.nextInt(15);
                    boolean reversed = r.nextBoolean();
                    int shape = r.nextInt(6);
                    Projection projection = Projection.values()[r.nextInt(Projection.values().length)];
                    int loKey = r.nextInt(KEYS + 1);
                    int hiKey = loKey + r.nextInt(6);
                    ColumnFilter colFilter = projection.filter(meta, loKey, hiKey);

                    ClusteringIndexFilter filter;
                    DataLimits dataLimits = DataLimits.NONE;
                    boolean wholePartition = false;
                    int rowLimit = Integer.MAX_VALUE;
                    NavigableSet<Clustering<?>> names = null;
                    switch (shape)
                    {
                        case 0:
                            filter = new ClusteringIndexSliceFilter(Slices.ALL, reversed);
                            wholePartition = true;
                            break;
                        case 1:
                            Slices inclusiveSlice = Slices.with(meta.comparator,
                                                                Slice.make(ClusteringBound.inclusiveStartOf(Clustering.make(Int32Type.instance.decompose(lo))),
                                                                           ClusteringBound.inclusiveEndOf(Clustering.make(Int32Type.instance.decompose(hi)))));
                            filter = new ClusteringIndexSliceFilter(inclusiveSlice, reversed);
                            break;
                        case 2:
                            Slices gtSlice = Slices.with(meta.comparator,
                                                         Slice.make(ClusteringBound.exclusiveStartOf(Clustering.make(Int32Type.instance.decompose(lo))),
                                                                    ClusteringBound.TOP));
                            filter = new ClusteringIndexSliceFilter(gtSlice, reversed);
                            dataLimits = DataLimits.cqlLimits(limit);
                            rowLimit = limit;
                            break;
                        case 3:
                            filter = new ClusteringIndexSliceFilter(Slices.ALL, reversed);
                            dataLimits = DataLimits.cqlLimits(limit);
                            wholePartition = true;
                            rowLimit = limit;
                            break;
                        case 4:
                            names = new TreeSet<>(meta.comparator);
                            names.add(Clustering.make(Int32Type.instance.decompose(lo)));
                            names.add(Clustering.make(Int32Type.instance.decompose(hi)));
                            names.add(Clustering.make(Int32Type.instance.decompose((lo + hi) / 2)));
                            filter = new ClusteringIndexNamesFilter(names, reversed);
                            break;
                        default:
                            Slices ltSlice = Slices.with(meta.comparator,
                                                         Slice.make(ClusteringBound.BOTTOM,
                                                                    ClusteringBound.exclusiveEndOf(Clustering.make(Int32Type.instance.decompose(lo)))));
                            filter = new ClusteringIndexSliceFilter(ltSlice, reversed);
                            break;
                    }

                    DecoratedKey dk = cfs.decorateKey(Int32Type.instance.decompose(pk));
                    ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                                        FBUtilities.nowInSeconds(),
                                                                        colFilter,
                                                                        RowFilter.none(),
                                                                        dataLimits,
                                                                        dk,
                                                                        filter);

                    List<List<Object>> expected = expectedRows(model.get(pk), pk, shape, lo, hi, reversed, wholePartition, rowLimit, projection, loKey, hiKey);
                    for (ResponseUse use : new ResponseUse[]{ ResponseUse.MERGED, ResponseUse.SINGLE, ResponseUse.COMPARED })
                    {
                        assertEquals("seed=" + seed + " step=" + step + " shape=" + shape + " reversed=" + reversed + " pk=" + pk + " lo=" + lo + " hi=" + hi
                                     + " projection=" + projection + " keys=" + loKey + ".." + hiKey + " use=" + use,
                                     expected, readViaTrieExecutor(cmd, cfs, meta, projection, use));
                    }
                }
            }
        }
    }

    private static List<List<Object>> expectedRows(Part p,
                                                   int pk,
                                                   int shape,
                                                   int lo,
                                                   int hi,
                                                   boolean reversed,
                                                   boolean wholePartition,
                                                   int rowLimit,
                                                   Projection projection,
                                                   int loKey,
                                                   int hiKey)
    {
        List<List<Object>> out = new ArrayList<>();
        if (p == null)
            return out;
        boolean any = false;
        Collection<Map.Entry<Integer, Object[]>> entries = (reversed ? p.rows.descendingMap() : p.rows).entrySet();
        for (Map.Entry<Integer, Object[]> e : entries)
        {
            int ck = e.getKey();
            if (shape == 1 && (ck < lo || ck > hi))
                continue;
            if (shape == 2 && ck <= lo)
                continue;
            if (shape == 4 && ck != lo && ck != hi && ck != (lo + hi) / 2)
                continue;
            if (shape == 5 && ck >= lo)
                continue;
            any = true;
            if (out.size() < rowLimit)
                out.add(projectRow(pk, ck, p.s, e.getValue(), projection, loKey, hiKey));
        }
        if (!any && wholePartition && p.s != null && projection.hasStatic())
            out.add(projectRow(pk, null, p.s, new Object[LIVENESS + 1], projection, loKey, hiKey));
        return out;
    }

    private static List<Object> projectRow(int pk, Integer ck, String s, Object[] row, Projection projection, int loKey, int hiKey)
    {
        List<Object> vals = new ArrayList<>();
        vals.add(pk);
        vals.add(ck);
        vals.add(projection.hasStatic() ? s : null);
        for (int column : projection.columns())
        {
            Object value = row[column];
            if (column == M && value != null)
            {
                Map<Integer, Object> selected = new TreeMap<>();
                for (Map.Entry<?, ?> e : ((Map<?, ?>) value).entrySet())
                {
                    if (projection.hasKey((Integer) e.getKey(), loKey, hiKey))
                        selected.put((Integer) e.getKey(), e.getValue());
                }
                value = selected.isEmpty() ? null : selected;
            }
            vals.add(value);
        }
        return vals;
    }

    private static List<List<Object>> readViaTrieExecutor(ReadCommand cmd, ColumnFamilyStore cfs, TableMetadata meta, Projection projection, ResponseUse use)
    {
        List<List<Object>> actual = new ArrayList<>();
        try (ReadExecutionController controller = cmd.executionController(false);
             PartitionIterator partitions = TrieReadResult.single(cmd, meta, (TrieReadResponse.TrieDataResponse)
                                                                             (use == ResponseUse.SINGLE ? TrieLocalReadExecutor.executeForSingleResponse(cmd, cfs, controller)
                                                                              : use == ResponseUse.COMPARED ? TrieLocalReadExecutor.executeProjected(cmd, cfs, controller)
                                                                              : TrieLocalReadExecutor.execute(cmd, cfs, controller))).toPartitionIterator())
        {
            while (partitions.hasNext())
            {
                try (RowIterator rows = partitions.next())
                {
                    int pk = Int32Type.instance.compose(rows.partitionKey().getKey());
                    Cell<?> sCell = projection.hasStatic() ? rows.staticRow().getCell(column(meta, "s")) : null;
                    String sVal = sCell != null ? UTF8Type.instance.compose(sCell.buffer()) : null;
                    boolean emittedRegular = false;
                    while (rows.hasNext())
                    {
                        emittedRegular = true;
                        Row r = rows.next();
                        // Other cells can be in the response to tell that the row exists.
                        actual.add(readRow(pk, Int32Type.instance.compose(r.clustering().bufferAt(0)), sVal,
                                           r.withOnlyQueriedData(cmd.columnFilter()), meta, projection));
                    }
                    if (!emittedRegular && sVal != null)
                        actual.add(readRow(pk, null, sVal, null, meta, projection));
                }
            }
        }
        return actual;
    }

    private static List<Object> readRow(int pk, Integer ck, String s, Row row, TableMetadata meta, Projection projection)
    {
        List<Object> vals = new ArrayList<>();
        vals.add(pk);
        vals.add(ck);
        vals.add(s);
        for (int index : projection.columns())
        {
            ColumnMetadata column = column(meta, COLUMNS[index]);
            if (!column.isComplex())
            {
                Cell<?> cell = row != null ? row.getCell(column) : null;
                vals.add(cell != null ? column.type.compose(cell.buffer()) : null);
                continue;
            }
            Map<Integer, Object> cells = new TreeMap<>();
            ComplexColumnData data = row != null ? row.getComplexColumnData(column) : null;
            if (data != null)
            {
                for (Cell<?> cell : data)
                {
                    ByteBuffer path = cell.path().get(0);
                    cells.put(index == U ? (int) ShortType.instance.compose(path) : Int32Type.instance.compose(path),
                              (index == U ? Int32Type.instance : UTF8Type.instance).compose(cell.buffer()));
                }
            }
            vals.add(cells.isEmpty() ? null : cells);
        }
        return vals;
    }
}
