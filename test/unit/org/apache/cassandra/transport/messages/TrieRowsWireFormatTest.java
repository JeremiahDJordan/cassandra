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

package org.apache.cassandra.transport.messages;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Reads the tries of `TRIE_ROWS` results as a client does, from the bytes alone. This only shares the encoding of numbers and
/// keys with the server, so that a change of the format that clients would have to follow fails here.
public class TrieRowsWireFormatTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static SSTableFormat<?, ?> savedFormat;
    private static boolean savedTrieReadPath;
    private static boolean savedTrieNativeProtocol;

    @BeforeClass
    public static void setupClass()
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        savedTrieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        savedTrieNativeProtocol = DatabaseDescriptor.isTrieNativeProtocolEnabled();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        requireNetwork();
    }

    @After
    public void restoreFlags()
    {
        DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadPath);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(savedTrieNativeProtocol);
    }

    @AfterClass
    public static void restoreClass()
    {
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
    }

    @Test
    public void testCollectionsOfAllSizes() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk int, ck int, st int static, v text, m map<text, text>, s set<bigint>, l list<int>, u " + udt + ", " +
                    "PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();
        // the last one is not packed
        int[] sizes = { 0, 1, 2, 17, 40, 300, 3000 };
        for (int round = 0; round < 2; round++)
        {
            for (int ck = 0; ck < 2 * sizes.length; ck++)
            {
                Map<String, String> m = new TreeMap<>();
                Set<Long> s = new TreeSet<>();
                List<Integer> l = new ArrayList<>();
                for (int i = round; i < sizes[ck / 2]; i += 2)
                {
                    m.put("key" + i, i % 7 == 0 ? "" : "value " + i);
                    s.add((long) i * i);
                    if (i < 100)
                        l.add(i);
                }
                String values = "v = ?, m = m + ?, s = s + ?, l = l + ?, u.a = ?";
                execute("UPDATE %s SET " + values + " WHERE pk = 1 AND ck = ?", "row " + ck, m, s, l, ck, ck);
                if (ck % 2 == 0)
                    execute("INSERT INTO %s (pk, ck, u, st) VALUES (1, ?, {a: 1, b: ?}, 5)", ck, "b" + ck);
                if (round == 1 && !m.isEmpty())
                    execute("DELETE m['key1'], s[1] FROM %s WHERE pk = 1 AND ck = ?", ck);
            }
            execute("INSERT INTO %s (pk, ck, m) VALUES (2, 1, {'a': 'b'}) USING TTL 100000");
            assertDecodedRows(false);
            flush();
            assertDecodedRows(round == 0);
        }
        compact();
        assertDecodedRows(true);
    }

    /// Queries whose results are the same whether they are decoded here or read by the server.
    private void assertDecodedRows(boolean isFromOneSSTable) throws Throwable
    {
        for (String restriction : new String[]{ "WHERE pk = 1", "WHERE pk = 1 AND ck > 3", "WHERE pk = 1 AND ck = 7", "WHERE pk = 1 ORDER BY ck DESC", "WHERE pk IN (1, 2)", "" })
        {
            DatabaseDescriptor.setTrieReadPathEnabled(false);
            List<String> expected = new ArrayList<>();
            for (UntypedResultSet.Row row : execute("SELECT ck, v, m, s, l, u.a AS a, u.b AS b FROM %s " + restriction))
            {
                Map<Integer, String> u = new TreeMap<>();
                if (row.has("a"))
                    u.put(0, Integer.toString(row.getInt("a")));
                if (row.has("b"))
                    u.put(1, row.getString("b"));
                expected.add(row(row.getInt("ck"),
                                 row.has("v") ? row.getString("v") : null,
                                 row.has("m") ? row.getMap("m", UTF8Type.instance, UTF8Type.instance) : Map.of(),
                                 row.has("s") ? row.getSet("s", LongType.instance) : Set.of(),
                                 row.has("l") ? row.getList("l", Int32Type.instance) : List.of(),
                                 u));
            }

            DatabaseDescriptor.setTrieReadPathEnabled(true);
            DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
            ResultMessage.TrieRows result = (ResultMessage.TrieRows) readTrieRows("SELECT ck, v, m, s, l, u FROM %s " + restriction);
            try
            {
                List<String> decoded = new ArrayList<>();
                int packed = 0;
                for (ResultMessage.TrieRows.Segment segment : result.segments)
                {
                    TrieDecoder decoder = new TrieDecoder(currentTableMetadata(), segment);
                    decoded.addAll(decoder.decode());
                    packed += decoder.packedCount;
                }
                assertEquals(restriction, expected, decoded);
                if (isFromOneSSTable && !restriction.contains("DESC"))
                    assertTrue(restriction, packed > 0);
            }
            finally
            {
                result.release();
            }
        }
    }

    private ResultMessage<?> readTrieRows(String query)
    {
        ClientState clientState = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        clientState.setTrieFormatEnabled(true);
        QueryState state = new QueryState(clientState);
        CQLStatement statement = QueryProcessor.parseStatement(formatQuery(query), clientState);
        QueryOptions options = QueryOptions.create(ConsistencyLevel.ONE, Collections.emptyList(), false, PageSize.NONE, null, null, ProtocolVersion.V5, null);
        CoordinatorWarnings.init();
        try
        {
            return QueryProcessor.instance.processStatement(statement, state, options, Dispatcher.RequestTime.forImmediateExecution());
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
    }

    private static String row(int ck, String v, Map<String, String> m, Set<Long> s, List<Integer> l, Map<Integer, String> u)
    {
        return ck + " " + v + " " + new TreeMap<>(m) + " " + new TreeSet<>(s) + " " + l + " " + u;
    }

    private static final class TrieDecoder
    {
        private static final String[] REGULAR_COLUMNS = { "v", "m", "s", "l", "u" };
        private static final int[] LENGTHS_OF_ALL = { -1, 0, 1, 2, 4, 8, 16 };
        /// The number of codes of each kind of leaf with a path, which start at 20.
        private static final int[] LEAF_CODES = { 4, 6, 8, 4, 14, 16, 12, 16 };
        private static final int[] LEAF_TERMINATORS = { 0, 1, 2, 0, 1, 2, 1, 2 };

        private final TableMetadata table;
        private final ResultMessage.TrieRows.Segment segment;
        private final byte[] trie;
        private final List<String> rows = new ArrayList<>();
        int packedCount;

        /// Where the row being read starts in the path, or -1, and its values by the index of the column in the trie.
        private int rowLength = -1;
        private int partitionLength;
        private Map<String, Map<ByteBuffer, ByteBuffer>> values;
        /// The regular columns by their index in the trie.
        private final Map<Integer, ColumnMetadata> columns = new HashMap<>();

        TrieDecoder(TableMetadata table, ResultMessage.TrieRows.Segment segment)
        {
            this.table = table;
            this.segment = segment;
            this.trie = segment.liveTrieBytesCopy();
            for (int i = 0; i < REGULAR_COLUMNS.length; i++)
            {
                // the first of the selected columns is the clustering
                int index = i;
                for (int j = 0; j < segment.regularResultSlots.length; j++)
                {
                    if (segment.regularResultSlots[j] == i + 1)
                        index = segment.regularTrieColIds[j];
                }
                columns.put(index, table.getColumn(ByteBufferUtil.bytes(REGULAR_COLUMNS[i])));
            }
        }

        List<String> decode()
        {
            if (trie.length > 0)
                readNode(trie.length, new byte[0]);
            if (segment.isReversed())
                Collections.reverse(rows);
            assertEquals(segment.segmentRowCount, rows.size());
            return rows;
        }

        private int at(int position)
        {
            return trie[position] & 0xFF;
        }

        private static byte[] concat(byte[] a, byte... b)
        {
            byte[] both = Arrays.copyOf(a, a.length + b.length);
            System.arraycopy(b, 0, both, a.length, b.length);
            return both;
        }

        /// An unsigned number of `length` bytes with the lowest one first.
        private int pointer(int start, int length)
        {
            int value = 0;
            for (int i = length - 1; i >= 0; i--)
                value = value << 8 | at(start + i);
            return value;
        }

        /// A variable-length number that ends at `end` with its bytes in reverse, and where it starts.
        private int[] reversedVInt(int end)
        {
            byte[] bytes = new byte[9];
            for (int i = 0; i < 9 && end - 1 - i >= 0; i++)
                bytes[i] = trie[end - 1 - i];
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            int value = (int) VIntCoding.getUnsignedVInt(buffer, 0);
            return new int[]{ value, end - VIntCoding.computeUnsignedVIntSize(value) };
        }

        /// Reads the node that ends at `position` and all below it.
        private void readNode(int position, byte[] path)
        {
            int start = position - 1;
            int code = at(start);
            if (code < 0x70)
            {
                readLeaf(code, start, path);
            }
            else if (code < 0x80)
            {
                int length = (code & 0xF) + 1;
                if (length == 16)
                    length = at(--start) + 1;
                start -= length;
                readNode(start, concat(path, Arrays.copyOfRange(trie, start, start + length)));
            }
            else if (code < 0xC4)
            {
                readSparse(code, start, path);
            }
            else if (code >= 0xF8)
            {
                int length = (code & 7) + 1;
                start -= length;
                readNode(start - pointer(start, length), path);
            }
            else if (code >= 0xF0)
            {
                assertEquals("Content after the branch", 0, code & 2);
                int[] length = reversedVInt(start);
                start = length[1] - length[0];
                readContent(Arrays.copyOfRange(trie, start, length[1]), path);
                if ((code & 1) != 0)
                    readNode(start, path);
                leave(path);
            }
            else if (code >= 0xE8)
            {
                int length = (code & 7) + 1;
                start -= 256 * length;
                for (int i = 0; i < 256; i++)
                {
                    int delta = pointer(start + (255 - i) * length, length);
                    if (delta != (length == 4 ? -1 : (1 << 8 * length) - 1))
                        readNode(start - delta, concat(path, (byte) i));
                }
            }
            else
            {
                assertTrue("Unknown node " + code, code >= 0xE0);
                readBitmap(code, start, path);
            }
        }

        private void readLeaf(int code, int end, byte[] path)
        {
            if (code < 0x20)
            {
                readLeafContent(code >= 0x10, end - (code & 0xF), end, path);
                return;
            }
            int kind = 0;
            int inCode = code - 0x20;
            while (inCode >= LEAF_CODES[kind])
                inCode -= LEAF_CODES[kind++];
            int pathLength = inCode;
            if (inCode == LEAF_CODES[kind] - 1)
                pathLength = at(--end);
            end -= pathLength;
            path = concat(path, Arrays.copyOfRange(trie, end, end + pathLength));
            if (LEAF_TERMINATORS[kind] == 2)
                path = concat(path, (byte) 0);
            if (LEAF_TERMINATORS[kind] > 0)
                path = concat(path, (byte) 0x38);
            int[] length = kind < 6 ? reversedVInt(end) : new int[]{ 0, end };
            readLeafContent(kind >= 3, length[1] - length[0], length[1], path);
        }

        private void readLeafContent(boolean omitsByte, int start, int end, byte[] path)
        {
            byte[] content = Arrays.copyOfRange(trie, start, end);
            readContent(omitsByte ? concat(new byte[]{ 0x48 }, content) : content, path);
            leave(path);
        }

        private void readSparse(int code, int end, byte[] path)
        {
            boolean isWide = code >= 0xC0;
            boolean isLastNear = (code & (isWide ? 2 : 0x20)) != 0;
            int size = isWide ? (code & 1) + 3 : (code >> 4 & 1) + 1;
            int count = isWide || (code & 0xF) == 0xF ? at(--end) + 2 : (code & 0xF) + 2;
            int transitions = end - count;
            int start = transitions - (count - 1) * size;
            int[] children = new int[count];
            children[isLastNear ? count - 1 : 0] = start;
            // the size between a child and the next one, by the later of them
            for (int i = 1; i < count; i++)
            {
                int later = isLastNear ? count - i : i;
                int distance = pointer(start + (count - 1 - later) * size, size);
                children[isLastNear ? later - 1 : later] = children[isLastNear ? later : later - 1] - distance;
            }
            for (int i = 0; i < count; i++)
                readNode(children[i], concat(path, trie[end - 1 - i]));
        }

        private void readBitmap(int code, int end, byte[] path)
        {
            int length = (code & 7) + 1;
            int count = 0;
            for (int i = 0; i < 32; i++)
                count += Integer.bitCount(at(end - 1 - i));
            int start = end - 32 - (count - 1) * length;
            int child = 0;
            for (int transition = 0; transition < 256; transition++)
            {
                if ((at(end - 1 - transition / 8) >> transition % 8 & 1) == 0)
                    continue;
                int delta = child == 0 ? 0 : pointer(start + (count - 1 - child) * length, length);
                readNode(start - delta, concat(path, (byte) transition));
                child++;
            }
        }

        private void readContent(byte[] payload, byte[] path)
        {
            int type = payload[0] & 0xFF;
            if (type == 6 || type == 10)
            {
                partitionLength = path.length;
            }
            else if (type == 8 || type >= 0x20 && type < 0x40)
            {
                rowLength = path.length;
                values = new HashMap<>();
            }
            else if (type >= 0x40)
            {
                ByteSource.Peekable source = ByteSource.peekable(ByteSource.preencoded(path, rowLength, path.length - rowLength));
                ColumnMetadata column = columns.get((int) ByteSourceInverse.getVariableLengthUnsignedInteger(source));
                // the static column is not selected
                if (column == null || isStaticRow(path))
                    return;
                Map<ByteBuffer, ByteBuffer> cells = values.computeIfAbsent(column.name.toString(), name -> new LinkedHashMap<>());
                if (type >= 0x80)
                    readPackedCells(ByteBuffer.wrap(payload), cells);
                else
                    readCell(ByteBuffer.wrap(payload), column.isComplex() ? TrieBackedRow.cellPath(column, source).get(0) : null, cells);
            }
            else
            {
                assertEquals("Unknown content", 5, type);
            }
        }

        private void readCell(ByteBuffer payload, ByteBuffer path, Map<ByteBuffer, ByteBuffer> cells)
        {
            skipTimes(payload.get(), payload);
            cells.put(path, payload.slice());
        }

        private void readPackedCells(ByteBuffer payload, Map<ByteBuffer, ByteBuffer> cells)
        {
            packedCount++;
            int header = payload.get();
            int pathLengthOfAll = LENGTHS_OF_ALL[header >> 3 & 7];
            int valueLengthOfAll = LENGTHS_OF_ALL[header & 7];
            boolean hasHeaders = (header & 0x40) == 0;
            int number = readVInt(payload);
            assertEquals("Deletion of a column", 0, number & 1);
            for (int count = number >> 1; count > 0; count--)
            {
                if (hasHeaders)
                {
                    int cellHeader = payload.get();
                    hasHeaders = (cellHeader & 0x10) == 0;
                    skipTimes(cellHeader, payload);
                }
                ByteBuffer path = readBytes(payload, pathLengthOfAll);
                cells.put(path, readBytes(payload, valueLengthOfAll));
            }
            assertEquals(0, payload.remaining());
        }

        private static ByteBuffer readBytes(ByteBuffer from, int lengthOfAll)
        {
            int length = lengthOfAll >= 0 ? lengthOfAll : readVInt(from);
            ByteBuffer bytes = from.slice().limit(length);
            from.position(from.position() + length);
            return bytes;
        }

        /// Skips the timestamp, and what else a cell that expires has, which follow the header.
        private static void skipTimes(int header, ByteBuffer from)
        {
            assertEquals("Deleted cell", 0, header & 1);
            int times = (header & 4) == 0 ? 0 : (header & 2) != 0 ? 3 : 1;
            for (int i = 0; i < times; i++)
                from.position(from.position() + VIntCoding.computeUnsignedVIntSize(from, from.position()));
        }

        private static int readVInt(ByteBuffer from)
        {
            int value = VIntCoding.getUnsignedVInt32(from, from.position());
            from.position(from.position() + VIntCoding.computeUnsignedVIntSize(value));
            return value;
        }

        private boolean isStaticRow(byte[] path)
        {
            return TrieBackedPartition.isStaticClusteringPath(path, partitionLength, path.length - partitionLength);
        }

        /// Called after all below `path` is read.
        private void leave(byte[] path)
        {
            if (path.length != rowLength)
                return;
            rowLength = -1;
            if (isStaticRow(path))
                return;
            Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(table.comparator, path, partitionLength, path.length);
            Map<String, String> m = new TreeMap<>();
            cells("m").forEach((key, value) -> m.put(UTF8Type.instance.compose(key), UTF8Type.instance.compose(value)));
            Set<Long> s = new TreeSet<>();
            cells("s").forEach((element, value) -> s.add(LongType.instance.compose(element)));
            List<Integer> l = new ArrayList<>();
            cells("l").forEach((id, value) -> l.add(Int32Type.instance.compose(value)));
            Map<Integer, String> u = new TreeMap<>();
            cells("u").forEach((field, value) -> {
                int index = ShortType.instance.compose(field);
                u.put(index, index == 0 ? Int32Type.instance.compose(value).toString() : UTF8Type.instance.compose(value));
            });
            ByteBuffer v = cells("v").get(null);
            rows.add(row(ByteBufferUtil.toInt(clustering.bufferAt(0)), v == null ? null : UTF8Type.instance.compose(v), m, s, l, u));
        }

        private Map<ByteBuffer, ByteBuffer> cells(String column)
        {
            return values.getOrDefault(column, Collections.emptyMap());
        }
    }
}
