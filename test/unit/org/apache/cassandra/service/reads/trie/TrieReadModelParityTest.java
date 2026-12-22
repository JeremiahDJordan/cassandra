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
import java.util.Iterator;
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
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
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
    private static final int STEPS_PER_SEED = 350;

    private static WithProperties properties;
    private SSTableFormat<?, ?> savedFormat;

    private static final class Part
    {
        String s;
        final TreeMap<Integer, Object[]> rows = new TreeMap<>();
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
            createTable("CREATE TABLE %s (pk int, ck int, s text static, a text, b bigint, m map<int, text>, PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND " + compressionOpt);
            disableCompaction();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TableMetadata meta = cfs.metadata();
            ColumnMetadata colS = meta.getColumn(ByteBufferUtil.bytes("s"));
            ColumnMetadata colA = meta.getColumn(ByteBufferUtil.bytes("a"));
            ColumnMetadata colB = meta.getColumn(ByteBufferUtil.bytes("b"));
            ColumnMetadata colM = meta.getColumn(ByteBufferUtil.bytes("m"));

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
                        int kind = r.nextInt(12);
                        String ttl = r.nextInt(4) == 0 ? " AND TTL " + (100_000 + r.nextInt(5)) : "";
                        if (kind < 3)
                        {
                            String v = r.nextInt(12) == 0 ? "" : "a" + r.nextInt(500);
                            long b = r.nextInt(5) == 0 ? r.nextLong() : r.nextInt(100);
                            execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP " + ts + ttl, pk, ck, v, b);
                            Object[] row = p.rows.computeIfAbsent(ck, k -> new Object[4]);
                            row[0] = v;
                            row[1] = b;
                            row[3] = Boolean.TRUE;
                        }
                        else if (kind == 3)
                        {
                            String v = "s" + r.nextInt(100);
                            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP " + ts + ttl, pk, v);
                            p.s = v;
                        }
                        else if (kind == 4)
                        {
                            int k = r.nextInt(4);
                            String v = "m" + r.nextInt(100);
                            execute("UPDATE %s USING TIMESTAMP " + ts + ttl + " SET m[?] = ? WHERE pk = ? AND ck = ?", k, v, pk, ck);
                            Object[] row = p.rows.computeIfAbsent(ck, x -> new Object[4]);
                            if (row[2] == null)
                                row[2] = new TreeMap<Integer, String>();
                            @SuppressWarnings("unchecked")
                            Map<Integer, String> m = (Map<Integer, String>) row[2];
                            m.put(k, v);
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
                            {
                                row[0] = null;
                                if (row[1] == null && row[2] == null && row[3] == null)
                                    p.rows.remove(ck);
                            }
                        }
                        else if (kind == 10)
                        {
                            execute("DELETE m FROM %s USING TIMESTAMP " + ts + " WHERE pk = ? AND ck = ?", pk, ck);
                            Object[] row = p.rows.get(ck);
                            if (row != null)
                            {
                                row[2] = null;
                                if (row[0] == null && row[1] == null && row[3] == null)
                                    p.rows.remove(ck);
                            }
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
                    boolean projectSubset = r.nextInt(3) == 0;
                    ColumnFilter colFilter = projectSubset
                                             ? ColumnFilter.allRegularColumnsBuilder(meta, false).add(colS).add(colA).build()
                                             : ColumnFilter.all(meta);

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

                    List<List<Object>> expected = expectedRows(model.get(pk), pk, shape, lo, hi, reversed, wholePartition, rowLimit, projectSubset);
                    List<List<Object>> actual = readViaTrieExecutor(cmd, cfs, meta, colS, colA, colB, colM, projectSubset);
                    assertEquals("seed=" + seed + " step=" + step + " shape=" + shape + " reversed=" + reversed
                                 + " pk=" + pk + " lo=" + lo + " hi=" + hi + " subset=" + projectSubset,
                                 expected, actual);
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
                                                   boolean projectSubset)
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
                out.add(projectRow(pk, ck, p.s, e.getValue(), projectSubset));
        }
        if (!any && wholePartition && p.s != null)
            out.add(projectRow(pk, null, p.s, new Object[4], projectSubset));
        return out;
    }

    private static List<Object> projectRow(int pk, Integer ck, String s, Object[] row, boolean projectSubset)
    {
        List<Object> vals = new ArrayList<>(projectSubset ? 4 : 6);
        vals.add(pk);
        vals.add(ck);
        vals.add(s);
        vals.add(row[0]);
        if (!projectSubset)
        {
            vals.add(row[1]);
            vals.add(row[2] == null ? null : new TreeMap<>((Map<?, ?>) row[2]));
        }
        return vals;
    }

    private static List<List<Object>> readViaTrieExecutor(ReadCommand cmd,
                                                          ColumnFamilyStore cfs,
                                                          TableMetadata meta,
                                                          ColumnMetadata colS,
                                                          ColumnMetadata colA,
                                                          ColumnMetadata colB,
                                                          ColumnMetadata colM,
                                                          boolean projectSubset)
    {
        List<List<Object>> actual = new ArrayList<>();
        try (ReadExecutionController controller = cmd.executionController(false);
             PartitionIterator partitions = TrieReadResult.single(cmd, meta, (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller)).toPartitionIterator())
        {
            while (partitions.hasNext())
            {
                try (RowIterator rows = partitions.next())
                {
                    int pk = Int32Type.instance.compose(rows.partitionKey().getKey());
                    Row staticRow = rows.staticRow();
                    Cell<?> sCell = staticRow != null && !staticRow.isEmpty() ? staticRow.getCell(colS) : null;
                    String sVal = sCell != null ? UTF8Type.instance.compose(sCell.buffer()) : null;
                    boolean emittedRegular = false;
                    while (rows.hasNext())
                    {
                        emittedRegular = true;
                        Row r = rows.next();
                        int ck = Int32Type.instance.compose(r.clustering().bufferAt(0));
                        Cell<?> aCell = r.getCell(colA);
                        String aVal = aCell != null ? UTF8Type.instance.compose(aCell.buffer()) : null;
                        List<Object> vals = new ArrayList<>(projectSubset ? 4 : 6);
                        vals.add(pk);
                        vals.add(ck);
                        vals.add(sVal);
                        vals.add(aVal);
                        if (!projectSubset)
                        {
                            Cell<?> bCell = r.getCell(colB);
                            vals.add(bCell != null ? LongType.instance.compose(bCell.buffer()) : null);
                            ComplexColumnData mData = r.getComplexColumnData(colM);
                            Map<Integer, String> mVal = null;
                            if (mData != null && mData.cellsCount() > 0)
                            {
                                mVal = new TreeMap<>();
                                for (Iterator<Cell<?>> it = mData.iterator(); it.hasNext();)
                                {
                                    Cell<?> mc = it.next();
                                    ByteBuffer kBuf = mc.path().get(0);
                                    mVal.put(Int32Type.instance.compose(kBuf), UTF8Type.instance.compose(mc.buffer()));
                                }
                            }
                            vals.add(mVal);
                        }
                        actual.add(vals);
                    }
                    if (!emittedRegular && sVal != null)
                    {
                        List<Object> vals = new ArrayList<>(projectSubset ? 4 : 6);
                        vals.add(pk);
                        vals.add(null);
                        vals.add(sVal);
                        vals.add(null);
                        if (!projectSubset)
                        {
                            vals.add(null);
                            vals.add(null);
                        }
                        actual.add(vals);
                    }
                }
            }
        }
        return actual;
    }
}
