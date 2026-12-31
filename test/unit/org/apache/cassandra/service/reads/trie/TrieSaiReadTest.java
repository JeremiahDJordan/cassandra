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

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import javax.management.ObjectName;

import com.datastax.driver.core.SimpleStatement;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.IsBootstrappingException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.DefaultStorageHandler;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.StorageHandlerFactory;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieSchemaNormalizer;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.transport.messages.TrieLayoutDescriptor;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// SAI reads on the trie read path, compared with the legacy path; the tables use trie memtables and the default
/// sstable format.
public class TrieSaiReadTest extends SAITester
{
    private static WithProperties properties;
    private static volatile Set<String> notReadyTables = Collections.emptySet();

    public static final class ReadinessStorageHandlerFactory implements StorageHandlerFactory
    {
        @Override
        public StorageHandler create(SSTable.Owner owner, TableMetadataRef metadata, Directories directories, Tracker dataTracker)
        {
            return new DefaultStorageHandler(owner, metadata, directories, dataTracker)
            {
                @Override
                public boolean isReady()
                {
                    return !notReadyTables.contains(metadata.keyspace + '.' + metadata.name) && super.isReady();
                }
            };
        }
    }

    private static final String ANN = "SELECT pk, ck, meta FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 5";
    private static final String ANN_WITH_VECTOR = "SELECT pk, ck, v FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 5";

    private boolean savedTrieReadPath;
    private boolean savedTrieNativeProtocol;
    private final List<Message.Response> responsesToRelease = new ArrayList<>();

    @BeforeClass
    public static void setUpClass()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                              StorageCompatibilityMode.NONE.name())
                                         .set(CassandraRelevantProperties.REMOTE_STORAGE_HANDLER_FACTORY,
                                              ReadinessStorageHandlerFactory.class.getName());
        SAITester.setUpClass();
        requireNetwork();
        try
        {
            startJMXServer();
            createMBeanServerConnection();
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        if (properties != null)
            properties.close();
    }

    @Before
    public void saveFlags()
    {
        savedTrieReadPath = DatabaseDescriptor.isTrieReadPathEnabled();
        savedTrieNativeProtocol = DatabaseDescriptor.isTrieNativeProtocolEnabled();
    }

    @After
    public void restoreFlags()
    {
        notReadyTables = Collections.emptySet();
        releaseTrackedResponses();
        DatabaseDescriptor.setTrieReadPathEnabled(savedTrieReadPath);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(savedTrieNativeProtocol);
    }

    private void releaseTrackedResponses()
    {
        for (int i = 0; i < responsesToRelease.size(); i++)
            responsesToRelease.get(i).release();
        responsesToRelease.clear();
    }

    @Test
    public void testVectorTopK() throws Throwable
    {
        createVectorTable();
        for (int i = 0; i < 20; i++)
        {
            double angle = Math.toRadians(4 * i);
            execute("INSERT INTO %s (pk, ck, v, meta) VALUES (?, ?, ?, ?)", i % 4, i, vector((float) Math.cos(angle), (float) Math.sin(angle)), "m" + i);
            if (i == 9)
                flush();
        }

        for (String query : Arrays.asList(ANN, ANN_WITH_VECTOR))
            assertTopKParity(query, 5);
    }

    @Test
    public void testVectorTopKOmitsUnprojectedVectorOnTrieTable() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            int dims = 128;
            createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 128>, meta text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            for (int i = 0; i < 16; i++)
            {
                float[] vals = new float[dims];
                double angle = Math.toRadians(5 * i);
                vals[0] = (float) Math.cos(angle);
                vals[1] = (float) Math.sin(angle);
                for (int d = 2; d < dims; d++)
                    vals[d] = 0.001f * ((i + d) % 7);
                execute("INSERT INTO %s (pk, ck, v, meta) VALUES (?, ?, ?, ?)", i % 4, i, vector(vals), "m" + i);
            }
            flush();
            assertTrue("Expected flushed TrieTableReader", !getCurrentColumnFamilyStore().getLiveSSTables().isEmpty());
            for (SSTableReader reader : getCurrentColumnFamilyStore().getLiveSSTables())
                assertTrue("Expected TrieTableReader, got " + reader.getClass().getSimpleName(), reader instanceof TrieTableReader);

            StringBuilder qVec = new StringBuilder("[1.0, 0.0");
            for (int d = 2; d < dims; d++)
                qVec.append(", 0.0");
            qVec.append(']');

            String noVecQuery = "SELECT pk, ck, meta FROM %s ORDER BY v ANN OF " + qVec + " LIMIT 5";
            String withVecQuery = "SELECT pk, ck, v FROM %s ORDER BY v ANN OF " + qVec + " LIMIT 5";
            assertTopKParity(noVecQuery, 5);
            assertTopKParity(withVecQuery, 5);

            DatabaseDescriptor.setTrieReadPathEnabled(true);
            DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
            releaseTrackedResponses();
            long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
            ResultMessage.TrieRows noVecRes = (ResultMessage.TrieRows) executeCql(trieState(), noVecQuery, PageSize.NONE, null);
            ResultMessage.TrieRows withVecRes = (ResultMessage.TrieRows) executeCql(trieState(), withVecQuery, PageSize.NONE, null);
            assertTrue("Expected pooled direct buffer for ANN TRIE_ROWS", withVecRes.segments.get(0).liveTrieBuffer().isDirect());
            int noVecBytes = noVecRes.segments.get(0).liveTrieLength();
            int withVecBytes = withVecRes.segments.get(0).liveTrieLength();
            // 5 projected 128-dim float vectors add >= 2560 bytes; unprojected query must omit those vector bytes.
            assertTrue("Expected unprojected ANN trie bytes (" + noVecBytes + ") << projected (" + withVecBytes + ")",
                       withVecBytes >= 2560 && noVecBytes < 1024);
            releaseTrackedResponses();
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    @Test
    public void testVectorTopKSkipsDeletedVectorsAndRows() throws Throwable
    {
        createVectorTable();
        for (int i = 0; i < 12; i++)
        {
            double angle = Math.toRadians(5 * i);
            execute("INSERT INTO %s (pk, ck, v, meta) VALUES (?, ?, ?, ?)", i % 3, i, vector((float) Math.cos(angle), (float) Math.sin(angle)), "m" + i);
        }
        flush();
        execute("DELETE v FROM %s WHERE pk = 0 AND ck = 0");
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s SET v = [0.0, 1.0] WHERE pk = 2 AND ck = 2");

        List<List<Integer>> expected = legacyKeys(ANN);
        assertEquals(Arrays.asList(Arrays.asList(0, 3), Arrays.asList(1, 4), Arrays.asList(2, 5), Arrays.asList(0, 6), Arrays.asList(1, 7)), expected);
        assertTopKParity(ANN, 5);
        flush();
        assertTopKParity(ANN, 5);
    }

    @Test
    public void testOrderByColumnTopK() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, n int, meta text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 16; i++)
            execute("INSERT INTO %s (pk, ck, n, meta) VALUES (?, ?, ?, ?)", i % 5, i, (i * 7) % 16 - 8, "m" + i);
        flush();
        execute("DELETE n FROM %s WHERE pk = 0 AND ck = 5");

        assertTopKParity("SELECT pk, ck, meta FROM %s ORDER BY n ASC LIMIT 4", 4);
        assertTopKParity("SELECT pk, ck, n FROM %s ORDER BY n DESC LIMIT 4", 4);
        assertTopKParity("SELECT pk, ck, n FROM %s WHERE pk = 2 ORDER BY n DESC LIMIT 2", 2);
    }

    @Test
    public void testBm25TopK() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'apple')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 'apple apple banana')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (3, 1, 'apple banana cherry date elderberry fig')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (4, 1, 'banana cherry')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (5, 1, 'apple cherry date')");

        assertTopKParity("SELECT pk, ck FROM %s ORDER BY v BM25 OF 'apple' LIMIT 3", 3);
    }

    /// The filter needs the values of the column to order by, also if it is not selected.
    @Test
    public void testTopKFilteredByUnselectedSortColumn() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            for (SSTableFormat<?, ?> format : Arrays.asList(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createTable("CREATE TABLE %s (pk int, ck int, body text, v vector<float, 2>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
                createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'similarity_function': 'euclidean' }");
                String insert = "INSERT INTO %s (pk, ck, body, v) VALUES (?, ?, ?, ?)";
                execute(insert, 1, 1, "red shoe", vector(0f, 0f));
                execute(insert, 1, 2, "red shorts for running", vector(0f, 0.00001f));
                execute(insert, 2, 1, "red hat", vector(0f, 0.00002f));
                execute(insert, 2, 2, "blue shoe", vector(0f, 1f));
                flush();

                for (String columns : Arrays.asList("pk, ck", "pk, ck, body, v"))
                {
                    String select = "SELECT " + columns + " FROM %s WHERE ";
                    assertTopKParity(select + "body : 'shoe' ORDER BY body BM25 OF 'red' LIMIT 1", 1);
                    assertTopKParity(select + "body TOKEN_LIKE 'sho%%' ORDER BY body BM25 OF 'red' LIMIT 2", 2);
                    assertTopKParity(select + "GEO_DISTANCE(v, [0, 0]) < 100 ORDER BY v ANN OF [0, 0] LIMIT 3", 3);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    @Test
    public void testDisjunctiveBm25TopK() throws Throwable
    {
        testDisjunctiveBm25TopK(Version.GA);
        testDisjunctiveBm25TopK(Version.JA);
    }

    private void testDisjunctiveBm25TopK(Version version) throws Throwable
    {
        String keys = "SELECT pk, ck FROM %s ORDER BY v BM25 OF 'apple banana cherry' LIMIT ";
        String values = "SELECT pk, ck, v FROM %s ORDER BY v BM25 OF 'apple banana cherry' LIMIT ";
        String or = " WITH bm25_options = {'operator': 'OR'}";
        String two = " WITH bm25_options = {'minimum_should_match': '2'}";
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            SAIUtil.setCurrentVersion(version);
            for (SSTableFormat<?, ?> format : Arrays.asList(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
                disableCompaction();
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'apple banana cherry')");
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 'apple banana fig grape')");
                execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 'cherry fig grape kiwi lemon mango')");
                execute("INSERT INTO %s (pk, ck, v) VALUES (3, 1, 'fig')");
                execute("INSERT INTO %s (pk, ck, v) VALUES (4, 1, 'banana cherry fig grape kiwi lemon mango')");
                flush();
                for (String query : Arrays.asList(keys, values))
                {
                    assertTopKParity(query + 4 + or, 4);
                    assertTopKParity(query + 3 + two, 3);
                    assertEquals(Arrays.asList(1, 1), legacyKeys(query + 1 + or).get(0));
                }

                // the best row gets a lower score, one stops matching and another starts to
                execute("UPDATE %s SET v = 'apple fig grape kiwi lemon mango orange papaya' WHERE pk = 1 AND ck = 1");
                execute("UPDATE %s SET v = 'fig' WHERE pk = 4 AND ck = 1");
                execute("UPDATE %s SET v = 'apple banana cherry' WHERE pk = 3 AND ck = 1");
                for (int stage = 0; stage < 3; stage++)
                {
                    if (stage == 1)
                        flush();
                    else if (stage == 2)
                        compact();
                    for (String query : Arrays.asList(keys, values))
                    {
                        assertTopKParity(query + 4 + or, 4);
                        assertTopKParity(query + 2 + two, 2);
                        assertEquals(Arrays.asList(Arrays.asList(3, 1), Arrays.asList(1, 2)), legacyKeys(query + 10 + two));
                        List<List<Integer>> any = legacyKeys(query + 10 + or);
                        assertEquals(4, any.size());
                        assertEquals(Arrays.asList(3, 1), any.get(0));
                        assertEquals(Arrays.asList(1, 1), any.get(3));
                    }
                }
            }
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    @Test
    public void testFilteredReads() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, n int, meta text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 30; i++)
        {
            execute("INSERT INTO %s (pk, ck, n, meta) VALUES (?, ?, ?, ?)", i % 6, i, i % 10, "m" + i);
            if (i == 14)
                flush();
        }
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 9");

        for (String query : Arrays.asList("SELECT pk, ck, n FROM %s WHERE n >= 7",
                                          "SELECT pk, ck, n FROM %s WHERE n >= 7 AND meta = 'm17' ALLOW FILTERING",
                                          "SELECT pk, ck, n FROM %s WHERE pk = 1 AND n < 5",
                                          "SELECT pk, ck, n FROM %s WHERE n >= 2 LIMIT 4"))
        {
            List<List<Integer>> expected = legacyKeys(query);
            assertTrue(query, !expected.isEmpty());

            DatabaseDescriptor.setTrieReadPathEnabled(true);
            DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
            assertEquals(query, expected, netKeys(query));
            ResultMessage<?> result = executeCql(trieState(), query, PageSize.NONE, null);
            assertTrue(query, result instanceof ResultMessage.TrieRows);
            assertEquals(query, expected, trieRowsKeys((ResultMessage.TrieRows) result, query));

            List<List<Integer>> paged = new ArrayList<>();
            PagingState pagingState = null;
            do
            {
                ResultMessage<?> page = executeCql(trieState(), query, PageSize.inRows(2), pagingState);
                assertTrue(query, page instanceof ResultMessage.TrieRows);
                paged.addAll(trieRowsKeys((ResultMessage.TrieRows) page, query));
                pagingState = ((ResultMessage.TrieRows) page).metadata.getPagingState();
            }
            while (pagingState != null && paged.size() < 100);
            assertEquals(query, expected, paged);
            DatabaseDescriptor.setTrieReadPathEnabled(false);
        }

        // Also verify filtered SAI reads on a table with descending clustering order and LIMIT.
        createTable("CREATE TABLE %s (pk int, ck int, n int, PRIMARY KEY (pk, ck)) " +
                    "WITH CLUSTERING ORDER BY (ck DESC) AND memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        for (int ck : new int[]{ 1, 7, 13, 19, 25 })
            execute("INSERT INTO %s (pk, ck, n) VALUES (1, ?, ?)", ck, ck);
        flush();

        String descQuery = "SELECT pk, ck, n FROM %s WHERE pk = 1 AND n >= 0 LIMIT 2";
        List<List<Integer>> expectedDesc = legacyKeys(descQuery);
        assertEquals(Arrays.asList(Arrays.asList(1, 25), Arrays.asList(1, 19)), expectedDesc);
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        ResultMessage<?> descResult = executeCql(trieState(), descQuery, PageSize.NONE, null);
        assertTrue(descResult instanceof ResultMessage.TrieRows);
        assertEquals(expectedDesc, trieRowsKeys((ResultMessage.TrieRows) descResult, descQuery));
        DatabaseDescriptor.setTrieReadPathEnabled(false);
    }

    /// A read that reached its limit does not go through the other keys that the index has for the partition.
    @Test
    public void testLimitedFilteredReadOfWidePartition() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int ck = 0; ck < 3000; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'a')", ck);
        flush();

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        ObjectName decodes = objectName("PostingDecodes", KEYSPACE, currentTable(), index, "Postings");
        for (String query : Arrays.asList("SELECT ck FROM %s WHERE v = 'a' LIMIT 3", "SELECT ck FROM %s WHERE pk = 1 AND v = 'a' LIMIT 3"))
        {
            long before = (long) getMetricValue(decodes);
            assertRowsNet(executeNet(query), row(0), row(1), row(2));
            // The index has more than 20 blocks of postings.
            long read = (long) getMetricValue(decodes) - before;
            assertTrue(query + " decoded " + read + " blocks", read > 0 && read < 5);
        }
    }

    @Test
    public void testNegationWithOnlyStaticRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s set<int> static, t int static, l list<int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, s) VALUES (1, {1})");
        execute("INSERT INTO %s (pk, s) VALUES (2, {2})");
        execute("INSERT INTO %s (pk, t) VALUES (5, 1)");
        execute("INSERT INTO %s (pk, s, ck, l) VALUES (3, {1}, 1, [1])");
        execute("INSERT INTO %s (pk, s, ck, l) VALUES (4, {1}, 1, [2])");

        for (int i = 0; i < 2; i++)
        {
            for (String query : Arrays.asList("SELECT pk FROM %s WHERE s NOT CONTAINS 1 OR l NOT CONTAINS 1",
                                              "SELECT pk FROM %s WHERE pk = 1 AND (s NOT CONTAINS 1 OR l NOT CONTAINS 1)",
                                              "SELECT pk FROM %s WHERE pk = 2 AND (s NOT CONTAINS 1 OR l NOT CONTAINS 1)"))
            {
                DatabaseDescriptor.setTrieReadPathEnabled(false);
                List<Integer> expected = partitionKeys(query);
                DatabaseDescriptor.setTrieReadPathEnabled(true);
                assertEquals(query, expected, partitionKeys(query));
            }
            flush();
        }
    }

    @Test
    public void testReadsOfRandomDataMatchLegacyPath() throws Throwable
    {
        SSTableFormat<?, ?> savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            for (SSTableFormat<?, ?> format : new SSTableFormat<?, ?>[]{ savedFormat, TrieTableFormat.getInstance() })
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createTable("CREATE TABLE %s (pk int, ck int, s int static, ss set<int> static, a int, b text, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                disableCompaction();
                for (String target : new String[]{ "s", "ss", "a", "KEYS(m)" })
                    createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex'");
                Random random = new Random(1);
                for (int i = 0; i < 300; i++)
                {
                    writeAtRandom(random, i);
                    if (i % 100 == 60)
                        flush();
                    if (i % 100 == 99)
                        assertReadsMatchLegacyPath(random, i);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        }
    }

    private void writeAtRandom(Random random, int i) throws Throwable
    {
        int pk = random.nextInt(8);
        int ck = random.nextInt(12);
        switch (random.nextInt(12))
        {
            case 0:
                execute("UPDATE %s SET s = ?, ss = ss + ? WHERE pk = ?", random.nextInt(3), set(random.nextInt(3)), pk);
                break;
            case 1:
                execute("UPDATE %s SET ss = ss - ? WHERE pk = ?", set(random.nextInt(3)), pk);
                break;
            case 2:
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                break;
            case 3:
                execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", pk, ck, ck + 2);
                break;
            case 4:
                execute("DELETE a, m[1] FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                break;
            case 5:
                if (random.nextInt(4) == 0)
                    execute("DELETE FROM %s WHERE pk = ?", pk);
                break;
            case 6:
                execute("UPDATE %s USING TTL 100000 SET m[?] = ? WHERE pk = ? AND ck = ?", random.nextInt(3), i, pk, ck);
                break;
            default:
                // no two rows have the same value of the column to order by
                execute("INSERT INTO %s (pk, ck, a, b, m) VALUES (?, ?, ?, ?, ?)", pk, ck, i * 7919 % 1000, "b" + i % 3, map(random.nextInt(3), i, 5, i));
        }
    }

    private void assertReadsMatchLegacyPath(Random random, int i) throws Throwable
    {
        int a = random.nextInt(1000);
        List<String> queries = new ArrayList<>();
        for (String selected : new String[]{ "*", "pk, ck", "ck, m[1], s" })
        {
            for (String restriction : new String[]{ "a >= " + a,
                                                    "a >= " + a + " AND b = 'b1'",
                                                    "s = 1",
                                                    "ss CONTAINS 1",
                                                    "ss CONTAINS 1 AND a < " + a,
                                                    "ss NOT CONTAINS 1 OR a < " + a,
                                                    "m CONTAINS KEY 1",
                                                    "pk = " + i % 8 + " AND a >= 0",
                                                    "pk = " + i % 7 + " AND ck > 3 AND a >= 0",
                                                    "pk = " + i % 7 + " AND ck IN (1, 5, 7) AND a >= 0",
                                                    "pk = " + i % 6 + " AND ss NOT CONTAINS 1" })
            {
                for (String limit : new String[]{ "", " LIMIT 1", " LIMIT 7", " PER PARTITION LIMIT 2" })
                    queries.add("SELECT " + selected + " FROM %s WHERE " + restriction + limit + " ALLOW FILTERING");
            }
            queries.add("SELECT " + selected + " FROM %s ORDER BY a LIMIT 10");
            queries.add("SELECT " + selected + " FROM %s WHERE m CONTAINS KEY 1 ORDER BY a DESC LIMIT 5 ALLOW FILTERING");
            queries.add("SELECT " + selected + " FROM %s WHERE pk = " + i % 8 + " AND s = 1 ORDER BY a LIMIT 3 ALLOW FILTERING");
        }
        for (String query : queries)
        {
            DatabaseDescriptor.setTrieReadPathEnabled(false);
            List<String> expected = netRows(query, 1000);
            DatabaseDescriptor.setTrieReadPathEnabled(true);
            for (int pageSize : new int[]{ 1000, 1, 3 })
                assertEquals(query, expected, netRows(query, pageSize));
        }
    }

    private List<String> netRows(String query, int pageSize)
    {
        List<String> rows = new ArrayList<>();
        for (com.datastax.driver.core.Row row : sessionNet().execute(new SimpleStatement(formatQuery(query)).setFetchSize(pageSize)))
            rows.add(row.toString());
        return rows;
    }

    private List<Integer> partitionKeys(String query) throws Throwable
    {
        List<Integer> keys = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNet(query))
            keys.add(row.getInt("pk"));
        return keys;
    }

    @Test
    public void testScoreSidecarSerialization() throws IOException
    {
        float[] scores = { 0.5f, Float.NaN, -0.0f };
        TrieReadResponse.TrieDataResponse response = TrieReadResponse.TrieDataResponse.builder()
            .flags(TrieReadResponse.FLAG_SUMMARY_IS_EXACT | TrieReadResponse.FLAG_HAS_ROW_SCORES)
            .tableSchemaVersion(UUID.randomUUID())
            .generations(1L, 2L)
            .rowCount(scores.length)
            .logicalLiveDataSize(10L)
            .lastRow(ByteBufferUtil.bytes(7), new byte[]{ 0x40 })
            .liveTrie(new byte[]{ 1, 2, 3 }, 0L)
            .rowScores(scores)
            .build();

        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieReadResponse.serializer.serialize(response, out, MessagingService.current_version);
            bytes = out.toByteArray();
        }
        assertEquals(TrieReadResponse.serializer.serializedSize(response, MessagingService.current_version), bytes.length);

        TrieReadResponse.TrieDataResponse decoded;
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            decoded = (TrieReadResponse.TrieDataResponse) TrieReadResponse.serializer.deserialize(in, MessagingService.current_version);
        }
        try
        {
            assertTrue(decoded.hasRowScores());
            assertArrayEquals(scores, decoded.rowScores, 0f);
            assertEquals(Float.floatToRawIntBits(-0.0f), Float.floatToRawIntBits(decoded.rowScores[2]));
        }
        finally
        {
            decoded.release();
        }

        byte[] unknownFlag = bytes.clone();
        unknownFlag[1] |= 1 << 7;
        try (DataInputBuffer in = new DataInputBuffer(unknownFlag))
        {
            TrieReadResponse.serializer.deserialize(in, MessagingService.current_version);
            fail("Unknown trie read response flags must be rejected");
        }
        catch (IOException expected)
        {
            // expected
        }

        // Score sidecar with rowCount > liveTrieBytes.length must be rejected before allocation.
        TrieReadResponse.TrieDataResponse emptyLiveWithScores = TrieReadResponse.TrieDataResponse.builder()
            .flags(TrieReadResponse.FLAG_SUMMARY_IS_EXACT | TrieReadResponse.FLAG_HAS_ROW_SCORES)
            .tableSchemaVersion(UUID.randomUUID())
            .generations(1L, 2L)
            .rowCount(2)
            .logicalLiveDataSize(10L)
            .lastRow(ByteBufferUtil.bytes(7), new byte[]{ 0x40 })
            .rowScores(new float[]{ 1.0f, 0.5f })
            .build();
        byte[] oversized;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieReadResponse.serializer.serialize(emptyLiveWithScores, out, MessagingService.current_version);
            oversized = out.toByteArray();
        }
        try (DataInputBuffer in = new DataInputBuffer(oversized))
        {
            TrieReadResponse.serializer.deserialize(in, MessagingService.current_version);
            fail("Score sidecar with rowCount > liveTrieBytes.length must be rejected");
        }
        catch (IOException expected)
        {
            // expected
        }
    }

    @Test
    public void testValidateRowFilterRejectsUnsupportedFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, n int, meta text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");

        // SAI-backed filter passes validation.
        ReadCommand saiCmd = readCommand("SELECT pk, ck, n FROM %s WHERE n = 5");
        TrieReadVerbHandlers.validateRowFilter(saiCmd, getCurrentColumnFamilyStore());

        // Non-indexed ALLOW FILTERING filter has no SAI plan and must be rejected.
        ReadCommand unindexedCmd = readCommand("SELECT pk, ck, meta FROM %s WHERE meta = 'a' ALLOW FILTERING");
        try
        {
            TrieReadVerbHandlers.validateRowFilter(unindexedCmd, getCurrentColumnFamilyStore());
            fail("Unindexed row filter must be rejected by TrieReadVerbHandlers.validateRowFilter");
        }
        catch (IllegalStateException | InvalidRequestException expected)
        {
            // expected
        }

        // Empty row filter always passes.
        ReadCommand plainCmd = readCommand("SELECT pk, ck, n FROM %s WHERE pk = 1");
        assertEquals(RowFilter.none(), plainCmd.rowFilter());
        TrieReadVerbHandlers.validateRowFilter(plainCmd, getCurrentColumnFamilyStore());
    }

    @Test
    public void testTrieRowsRowOrderCodec()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        List<ColumnMetadata> projected = Collections.singletonList(table.getColumn(ByteBufferUtil.bytes("pk")));
        TrieLayoutDescriptor layout = TrieLayoutDescriptor.from(table, projected);
        ResultSet.ResultMetadata metadata = new ResultSet.ResultMetadata(new ArrayList<>(projected));

        ResultMessage.TrieRows decoded = roundTrip(new ResultMessage.TrieRows(metadata, layout, Collections.singletonList(segment(3, new int[]{ 2, 0, 1 }))));
        assertEquals(1, decoded.segments.size());
        assertTrue(decoded.segments.get(0).hasRowOrder());
        assertArrayEquals(new int[]{ 2, 0, 1 }, decoded.segments.get(0).rowOrder);

        assertRejected(new ResultMessage.TrieRows(metadata, layout, Collections.singletonList(segment(3, new int[]{ 0, 0, 1 }))));
        assertRejected(new ResultMessage.TrieRows(metadata, layout, Collections.singletonList(segment(3, new int[]{ 0, 1, 3 }))));
        assertRejected(new ResultMessage.TrieRows(metadata, layout, Arrays.asList(segment(2, new int[]{ 1, 0 }), segment(1, null))));
        assertRejected(new ResultMessage.TrieRows(metadata, layout, Collections.singletonList(
            new ResultMessage.TrieRows.Segment((byte) 0x20, 1, null, null, null, RefCountedTrieBuffer.wrapHeap(new byte[]{ 0 }), null))));

        ByteBuf truncated = Unpooled.buffer();
        try
        {
            ResultMessage.codec.encode(new ResultMessage.TrieRows(metadata, layout, Collections.singletonList(segment(3, new int[]{ 2, 0, 1 }))), truncated, ProtocolVersion.V5);
            truncated.writerIndex(truncated.writerIndex() - 1);
            ResultMessage.codec.decode(truncated, ProtocolVersion.V5);
            fail("A truncated row order must be rejected");
        }
        catch (ProtocolException expected)
        {
            // expected
        }
        finally
        {
            truncated.release();
        }
    }

    private void createVectorTable()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, meta text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
    }

    /// Runs `query` on the legacy path and checks that legacy clients and `TRIE_FORMAT=1` clients get the same rows
    /// in the same order with the trie read path enabled.
    private void assertTopKParity(String query, int limit) throws Throwable
    {
        List<List<Integer>> expected = legacyKeys(query);
        assertEquals(query, limit, expected.size());

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        try
        {
            ReadCommand command = readCommand(query);
            try (TrieReadResult direct = command instanceof PartitionRangeReadCommand
                                         ? TrieCoordinatorExecutor.tryExecuteTopKRange((PartitionRangeReadCommand) command, ConsistencyLevel.ONE, Dispatcher.RequestTime.forImmediateExecution())
                                         : TrieCoordinatorExecutor.tryExecuteSinglePartition((SinglePartitionReadCommand) command, ConsistencyLevel.ONE, Dispatcher.RequestTime.forImmediateExecution()))
            {
                assertNotNull("Top-k read must run on the trie read path: " + query, direct);
                assertNotNull(direct.rowOrder());
            }

            assertEquals(query, expected, netKeys(query));

            ResultMessage<?> ordered = executeCql(trieState(), query, PageSize.NONE, null);
            assertTrue(query, ordered instanceof ResultMessage.TrieRows);
            ResultMessage.TrieRows trieRows = (ResultMessage.TrieRows) ordered;
            assertEquals(1, trieRows.segments.size());
            assertTrue(trieRows.segments.get(0).hasRowOrder());
            assertEquals(query, expected, trieRowsKeys(trieRows, query));
            assertWireProjectedRowsMatchLegacy(trieRows, query);

            // Top-k reads are not paged, whatever the page size.
            ResultMessage<?> smallPages = executeCql(trieState(), query, PageSize.inRows(2), null);
            assertTrue(query, smallPages instanceof ResultMessage.TrieRows);
            assertEquals(query, expected, trieRowsKeys((ResultMessage.TrieRows) smallPages, query));
            assertNull(((ResultMessage.TrieRows) smallPages).metadata.getPagingState());
        }
        finally
        {
            releaseTrackedResponses();
            DatabaseDescriptor.setTrieReadPathEnabled(false);
        }
    }

    private List<List<Integer>> legacyKeys(String query)
    {
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        List<List<Integer>> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query))
            keys.add(Arrays.asList(row.getInt("pk"), row.getInt("ck")));
        return keys;
    }

    private List<List<Integer>> netKeys(String query) throws Throwable
    {
        List<List<Integer>> keys = new ArrayList<>();
        for (com.datastax.driver.core.Row row : executeNet(query))
            keys.add(Arrays.asList(row.getInt("pk"), row.getInt("ck")));
        return keys;
    }

    /// Decodes the rows of a `TRIE_ROWS` response as a client would, in their row order if they have one.
    private List<List<Integer>> trieRowsKeys(ResultMessage.TrieRows rows, String query)
    {
        ReadCommand command = readCommand(query);
        TableMetadata table = command.metadata();
        ColumnMetadata[] statics = table.regularAndStaticColumns().statics.toArray(new ColumnMetadata[0]);
        ColumnMetadata[] regulars = table.regularAndStaticColumns().regulars.toArray(new ColumnMetadata[0]);
        List<List<Integer>> keys = new ArrayList<>();
        for (ResultMessage.TrieRows.Segment segment : rows.segments)
        {
            int[] staticIds = new int[statics.length];
            for (int i = 0; i < statics.length; i++)
                staticIds[i] = i;
            int[] regularIds = new int[regulars.length];
            for (int i = 0; i < regulars.length; i++)
                regularIds[i] = i;
            TrieReadResponse.TrieDataResponse response = TrieReadResponse.TrieDataResponse.builder()
                .flags(segment.isSinglePartition() ? TrieReadResponse.FLAG_SINGLE_PARTITION : 0)
                .tableSchemaVersion(UUID.randomUUID())
                .rowCount(segment.segmentRowCount)
                .singlePartitionKey(segment.singlePartitionKey)
                .liveEncodingStats(EncodingStats.NO_STATS)
                .staticColumns(names(statics, staticIds), staticIds)
                .regularColumns(names(regulars, regularIds), regularIds)
                .liveTrie(segment.liveTrieBytesCopy(), segment.liveTrieRootPos())
                .build();
            TrieReadResult result = new TrieReadResult(command, table, Collections.singletonList(response), segment.rowOrder);
            try (PartitionIterator partitions = result.toPartitionIterator())
            {
                while (partitions.hasNext())
                {
                    try (RowIterator partition = partitions.next())
                    {
                        int pk = Int32Type.instance.compose(partition.partitionKey().getKey());
                        while (partition.hasNext())
                        {
                            Row row = partition.next();
                            keys.add(Arrays.asList(pk, Int32Type.instance.compose(row.clustering().bufferAt(0))));
                        }
                    }
                }
            }
        }
        return keys;
    }

    /// Independently decodes projected row values directly from the wire `TrieLayoutDescriptor`, segment column-ID
    /// tables, `liveTrieBytes`, and `rowOrder`, and compares every projected column against legacy `ROWS` output.
    private void assertWireProjectedRowsMatchLegacy(ResultMessage.TrieRows trieRows, String query)
    {
        boolean saved = DatabaseDescriptor.isTrieReadPathEnabled();
        ResultMessage.Rows legacy;
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        try
        {
            ClientState plain = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
            legacy = (ResultMessage.Rows) executeCql(new QueryState(plain), query, PageSize.NONE, null);
        }
        finally
        {
            DatabaseDescriptor.setTrieReadPathEnabled(saved);
        }

        ReadCommand cmd = readCommand(query);
        TableMetadata table = cmd.metadata();
        TrieLayoutDescriptor layout = trieRows.layout;
        List<List<ByteBuffer>> decoded = new ArrayList<>();
        for (ResultMessage.TrieRows.Segment seg : trieRows.segments)
        {
            if (seg.segmentRowCount == 0)
                continue;
            org.apache.cassandra.db.SerializationHeader hdr =
                new org.apache.cassandra.db.SerializationHeader(false, table, table.regularAndStaticColumns(), EncodingStats.NO_STATS);
            DeserializationHelper des = new DeserializationHelper(table, MessagingService.VERSION_DS_23, DeserializationHelper.Flag.LOCAL);
            Trie<Object> trie = OnDiskTrie.open(seg.liveTrieBuffer(),
                                                new TrieTableSerDe.ContentSerDe(hdr, des, false),
                                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                false,
                                                seg.liveTrieRootPos());
            List<Integer> identityRegularSlots = new ArrayList<>();
            for (int s = 0; s < layout.projectionSlots.size(); s++)
            {
                byte sk = layout.projectionSlots.get(s).sourceKind;
                if (sk == TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE || sk == TrieLayoutDescriptor.SOURCE_REGULAR_COMPLEX)
                    identityRegularSlots.add(s);
            }
            List<List<ByteBuffer>> segRows = new ArrayList<>(seg.segmentRowCount);
            int[] colEnd = new int[1];
            try (Cursor<Object> cursor = trie.cursor(Direction.FORWARD))
            {
                TriePathReconstructor path = new TriePathReconstructor();
                long pos = cursor.getPositionAndAssertFresh();
                int pkDepth = seg.isSinglePartition() ? 0 : -1;
                ByteBuffer[] curPk = seg.isSinglePartition() ? new ByteBuffer[]{ seg.singlePartitionKey } : null;
                int rowDepth = -1;
                ByteBuffer[] curCk = null;
                ByteBuffer[] curSlotValues = null;
                boolean rowLive = false;
                while (true)
                {
                    int depth = path.keyPos;
                    if (rowDepth >= 0 && depth <= rowDepth)
                    {
                        if (rowLive)
                            segRows.add(projectWireRow(layout, curPk, curCk, curSlotValues));
                        rowDepth = -1;
                        rowLive = false;
                    }
                    Object content = BasicCursor.content(cursor, pos);
                    if (content != null)
                    {
                        if (TrieBackedPartition.isPartitionBoundary(content))
                        {
                            pkDepth = depth;
                            if (!seg.isSinglePartition())
                            {
                                ByteBuffer pkBuf = org.apache.cassandra.db.BufferDecoratedKey.fromByteComparable(
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, Arrays.copyOf(path.keyBytes, depth)),
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                    table.partitioner).getKey();
                                curPk = new ByteBuffer[]{ pkBuf };
                            }
                        }
                        else if (content instanceof org.apache.cassandra.db.LivenessInfo && rowDepth < 0 && depth > pkDepth)
                        {
                            if (!TrieBackedPartition.isStaticClusteringPath(path.keyBytes, pkDepth, depth - pkDepth))
                            {
                                rowDepth = depth;
                                int ckOff = pkDepth;
                                int ckLen = depth - pkDepth;
                                org.apache.cassandra.db.Clustering<?> ck = table.comparator.clusteringFromByteComparable(
                                    org.apache.cassandra.db.marshal.ByteBufferAccessor.instance,
                                    v -> ByteSource.preencoded(path.keyBytes, ckOff, ckLen),
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION);
                                curCk = new ByteBuffer[ck.size()];
                                for (int c = 0; c < ck.size(); c++)
                                    curCk[c] = ck.bufferAt(c);
                                curSlotValues = new ByteBuffer[layout.projectionSlots.size()];
                                rowLive = !((org.apache.cassandra.db.LivenessInfo) content).isEmpty();
                            }
                        }
                        else if (content instanceof CellData && rowDepth >= 0 && curSlotValues != null)
                        {
                            rowLive = true;
                            int trieColId = TrieSchemaNormalizer.decodeColumnIndexAndEnd(path.keyBytes, rowDepth, depth, colEnd);
                            if (seg.hasColumnRemap())
                            {
                                for (int m = 0; m < seg.regularTrieColIds.length; m++)
                                {
                                    if (seg.regularTrieColIds[m] == trieColId)
                                        curSlotValues[seg.regularResultSlots[m]] = ((CellData<?, ?>) content).buffer();
                                }
                            }
                            else if (trieColId >= 0 && trieColId < identityRegularSlots.size())
                            {
                                curSlotValues[identityRegularSlots.get(trieColId)] = ((CellData<?, ?>) content).buffer();
                            }
                        }
                    }
                    long next = cursor.advanceMultiple(path);
                    if (Cursor.isExhausted(next))
                        break;
                    path.advanceTo(pos, next);
                    pos = next;
                }
                if (rowDepth >= 0 && rowLive)
                    segRows.add(projectWireRow(layout, curPk, curCk, curSlotValues));
            }
            assertEquals("Wire segment row count mismatch", seg.segmentRowCount, segRows.size());
            if (seg.hasRowOrder())
            {
                for (int idx : seg.rowOrder)
                    decoded.add(segRows.get(idx));
            }
            else
            {
                decoded.addAll(segRows);
            }
        }
        assertEquals("Projected wire row count mismatch for " + query, legacy.result.rows.size(), decoded.size());
        int projectedCount = legacy.result.metadata.getColumnCount();
        for (int r = 0; r < legacy.result.rows.size(); r++)
            assertEquals("Projected row " + r + " mismatch for " + query,
                         legacy.result.rows.get(r).subList(0, projectedCount),
                         decoded.get(r));
    }

    private static List<ByteBuffer> projectWireRow(TrieLayoutDescriptor layout,
                                                   ByteBuffer[] pk,
                                                   ByteBuffer[] ck,
                                                   ByteBuffer[] slotValues)
    {
        List<ByteBuffer> row = new ArrayList<>(layout.projectionSlots.size());
        for (int i = 0; i < layout.projectionSlots.size(); i++)
        {
            TrieLayoutDescriptor.ProjectionSlot slot = layout.projectionSlots.get(i);
            if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_PK_COMP)
                row.add(pk[slot.index]);
            else if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_CK_COMP)
                row.add(ck[slot.index]);
            else if (slot.sourceKind == TrieLayoutDescriptor.SOURCE_REGULAR_SIMPLE)
                row.add(slotValues[i]);
            else
                row.add(null);
        }
        return row;
    }

    private static ByteBuffer[] names(ColumnMetadata[] columns, int[] ids)
    {
        ByteBuffer[] names = new ByteBuffer[ids.length];
        for (int i = 0; i < ids.length; i++)
            names[i] = columns[ids[i]].name.bytes;
        return names;
    }

    private ReadCommand readCommand(String query)
    {
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery(query), ClientState.forInternalCalls());
        ReadQuery readQuery = statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        if (readQuery instanceof SinglePartitionReadCommand.Group)
            return ((SinglePartitionReadCommand.Group) readQuery).queries.get(0);
        return (ReadCommand) readQuery;
    }

    private static QueryState trieState()
    {
        ClientState state = ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042));
        state.setTrieFormatEnabled(true);
        return new QueryState(state);
    }

    private ResultMessage<?> executeCql(QueryState state, String query, PageSize pageSize, PagingState pagingState)
    {
        CQLStatement statement = QueryProcessor.parseStatement(formatQuery(query), state.getClientState());
        QueryOptions options = QueryOptions.create(ConsistencyLevel.ONE,
                                                   Collections.emptyList(),
                                                   false,
                                                   pageSize,
                                                   pagingState,
                                                   null,
                                                   ProtocolVersion.V5,
                                                   null);
        ResultMessage<?> res = QueryProcessor.instance.processStatement(statement, state, options, Dispatcher.RequestTime.forImmediateExecution());
        if (res != null)
            responsesToRelease.add(res);
        return res;
    }

    private static ResultMessage.TrieRows.Segment segment(int rowCount, int[] rowOrder)
    {
        byte flags = rowOrder == null ? 0 : ResultMessage.TrieRows.SEGMENT_FLAG_HAS_ROW_ORDER;
        return new ResultMessage.TrieRows.Segment(flags, rowCount, null, null, null, RefCountedTrieBuffer.wrapHeap(new byte[]{ 0 }), rowOrder);
    }

    private static ResultMessage.TrieRows roundTrip(ResultMessage.TrieRows message)
    {
        ByteBuf buffer = Unpooled.buffer();
        try
        {
            ResultMessage.codec.encode(message, buffer, ProtocolVersion.V5);
            assertEquals(ResultMessage.codec.encodedSize(message, ProtocolVersion.V5), buffer.readableBytes());
            return (ResultMessage.TrieRows) ResultMessage.codec.decode(buffer, ProtocolVersion.V5);
        }
        finally
        {
            buffer.release();
        }
    }

    private static void assertRejected(ResultMessage.TrieRows message)
    {
        try
        {
            roundTrip(message);
            fail("Malformed TRIE_ROWS segment must be rejected");
        }
        catch (ProtocolException expected)
        {
            // expected
        }
    }

    @Test
    public void testSinglePassCandidateRowAndFallbackPaths() throws Throwable
    {
        // Covers single-pass CandidatePartition row read + emitCollectedOrFallback across:
        // unprojected vector (skipValueCopyColIdx), projected vector, complex columns, tombstones, and multi-source fallback.
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, score int, meta text, tags map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(score) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, ck, v, score, meta, tags) VALUES (1, 1, [1.0, 0.0], 100, 'm1', {'a': 1, 'b': 2})");
        execute("INSERT INTO %s (pk, ck, v, score, meta, tags) VALUES (1, 2, [0.9, 0.1], 80, 'm2', {'c': 3})");
        execute("INSERT INTO %s (pk, ck, v, score, meta, tags) VALUES (2, 1, [0.8, 0.2], 90, 'm3', {'d': 4})");
        execute("INSERT INTO %s (pk, ck, v, score, meta, tags) VALUES (2, 2, [0.1, 0.9], 70, 'm4', {'e': 5})");
        flush();

        // Single-source SSTable: unprojected vector, projected vector, complex column projection, and ORDER BY scalar.
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        assertTopKParity("SELECT pk, ck, meta FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 3", 3);
        assertTopKParity("SELECT pk, ck, v, meta FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 3", 3);
        assertTopKParity("SELECT pk, ck, score, meta FROM %s ORDER BY score DESC LIMIT 3", 3);
        assertComplexTopKParity("SELECT pk, ck, meta, tags FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 3", 3);
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());

        // Add memtable overlay (cell tombstone + updated score + map entry) so partitions become multi-source with deletions.
        execute("DELETE meta FROM %s WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s SET score = 95, tags['z'] = 9 WHERE pk = 2 AND ck = 2");

        assertTopKParity("SELECT pk, ck, meta FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 3", 3);
        assertComplexTopKParity("SELECT pk, ck, meta, tags FROM %s ORDER BY score DESC LIMIT 4", 4);
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    private void assertComplexTopKParity(String query, int limit) throws Throwable
    {
        DatabaseDescriptor.setTrieReadPathEnabled(false);
        List<List<Object>> expected = new ArrayList<>();
        for (com.datastax.driver.core.Row r : executeNet(query))
            expected.add(Arrays.asList(r.getInt("pk"), r.getInt("ck"), r.getString("meta"), r.getMap("tags", String.class, Integer.class)));
        assertEquals(query, limit, expected.size());

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);
        try
        {
            List<List<Object>> actual = new ArrayList<>();
            for (com.datastax.driver.core.Row r : executeNet(query))
                actual.add(Arrays.asList(r.getInt("pk"), r.getInt("ck"), r.getString("meta"), r.getMap("tags", String.class, Integer.class)));
            assertEquals(query, expected, actual);

            ResultMessage<?> ordered = executeCql(trieState(), query, PageSize.NONE, null);
            assertTrue(query, ordered instanceof ResultMessage.TrieRows);
            ResultMessage.TrieRows trieRows = (ResultMessage.TrieRows) ordered;
            assertEquals(1, trieRows.segments.size());
            assertTrue(trieRows.segments.get(0).hasRowOrder());
            List<List<Integer>> expectedKeys = new ArrayList<>(expected.size());
            for (List<Object> r : expected)
                expectedKeys.add(Arrays.asList((Integer) r.get(0), (Integer) r.get(1)));
            assertEquals(query, expectedKeys, trieRowsKeys(trieRows, query));
        }
        finally
        {
            releaseTrackedResponses();
            DatabaseDescriptor.setTrieReadPathEnabled(false);
        }
    }

    /// Elements of collections on both sides of the size up to which trie sstables pack them, whose deletions are in another
    /// sstable or the memtable.
    @Test
    public void testIndexedCollectionsDeletedInOtherSources() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        try
        {
            for (SSTableFormat<?, ?> format : Arrays.asList(BtiFormat.getInstance(), TrieTableFormat.getInstance()))
            {
                DatabaseDescriptor.setSelectedSSTableFormat(format);
                createTable("CREATE TABLE %s (pk int, ck int, b int, m map<int, text>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                createIndex("CREATE CUSTOM INDEX ON %s(values(m)) USING 'StorageAttachedIndex'");
                disableCompaction();
                for (int ck = 0; ck < 8; ck++)
                {
                    Map<Integer, String> m = new HashMap<>();
                    for (int i = 0; i < (ck % 2 == 0 ? 3 : 700); i++)
                        m.put(i, "v" + i);
                    execute("INSERT INTO %s (pk, ck, m) VALUES (1, ?, ?)", ck, m);
                }
                flush();
                execute("DELETE m FROM %s WHERE pk = 1 AND ck IN (0, 1)");
                execute("UPDATE %s SET m = {1 : 'other'} WHERE pk = 1 AND ck IN (2, 3)");
                flush();
                execute("DELETE m FROM %s WHERE pk = 1 AND ck IN (4, 5)");
                for (int stage = 0; stage < 4; stage++)
                {
                    if (stage == 1)
                        execute("ALTER TABLE %s ADD a int");
                    else if (stage == 2)
                        flush();
                    else if (stage == 3)
                        compact();
                    for (boolean enabled : new boolean[]{ false, true })
                    {
                        DatabaseDescriptor.setTrieReadPathEnabled(enabled);
                        assertRowsNet(executeNet("SELECT ck FROM %s WHERE m CONTAINS 'v1'"), row(6), row(7));
                        assertRowsNet(executeNet("SELECT ck, m FROM %s WHERE m CONTAINS 'other'"),
                                      row(2, Map.of(1, "other")),
                                      row(3, Map.of(1, "other")));
                        assertRowsNet(executeNet("SELECT ck FROM %s WHERE m CONTAINS 'v600'"), row(7));
                    }
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    /// Ordinary, filtered SAI, and sorted SAI reads on trie SSTables after adding or dropping column masks.
    @Test
    public void testReadsAfterColumnMaskChanges() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        boolean previousMasking = DatabaseDescriptor.getDynamicDataMaskingEnabled();
        try
        {
            DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
            DatabaseDescriptor.setDynamicDataMaskingEnabled(true);

            // Adding masks after index creation and flush
            createTable("CREATE TABLE %s (pk int, ck int, price int, tag int, v vector<float, 2>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            String priceIdx = createIndex("CREATE INDEX ON %s(price) USING 'sai'");
            String tagIdx = createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            for (int i = 0; i < 10; i++)
                execute("INSERT INTO %s (pk, ck, price, tag, v) VALUES (?, ?, ?, ?, ?)", i % 2, i, (i * 7) % 10, i == 5 ? 99 : i % 3, vector(1.0f - i * 0.05f, i * 0.05f));
            flush();

            alterTable("ALTER TABLE %s ALTER price MASKED WITH DEFAULT");
            alterTable("ALTER TABLE %s ALTER v MASKED WITH DEFAULT");
            assertMaskedReadParity(priceIdx, tagIdx);

            // Dropping masks that were present when the indexes were created
            createTable("CREATE TABLE %s (pk int, ck int, price int MASKED WITH DEFAULT, tag int, v vector<float, 2> MASKED WITH DEFAULT, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            String priceIdx2 = createIndex("CREATE INDEX ON %s(price) USING 'sai'");
            String tagIdx2 = createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            for (int i = 0; i < 10; i++)
                execute("INSERT INTO %s (pk, ck, price, tag, v) VALUES (?, ?, ?, ?, ?)", i % 2, i, (i * 7) % 10, i == 5 ? 99 : i % 3, vector(1.0f - i * 0.05f, i * 0.05f));
            flush();

            alterTable("ALTER TABLE %s ALTER price DROP MASKED");
            alterTable("ALTER TABLE %s ALTER v DROP MASKED");
            assertMaskedReadParity(priceIdx2, tagIdx2);
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(previousMasking);
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    private void assertMaskedReadParity(String priceIdx, String tagIdx) throws Throwable
    {
        String[] queries = new String[] {
            // ordinary reads (single-partition and range)
            "SELECT pk, ck, price FROM %s WHERE pk = 0",
            "SELECT pk, ck, price FROM %s",
            // unsorted SAI searches
            "SELECT pk, ck, price FROM %s WHERE price = 4",
            "SELECT pk, ck, price FROM %s WHERE price >= 2 AND price <= 5",
            "SELECT pk, ck, price FROM %s WHERE tag = 1",
            // sorted SAI searches (scalar and ANN, with and without filter, with and without sort column projected)
            "SELECT pk, ck, price FROM %s ORDER BY price ASC LIMIT 5",
            "SELECT pk, ck FROM %s ORDER BY price ASC LIMIT 5",
            "SELECT pk, ck, price FROM %s ORDER BY price DESC LIMIT 5",
            "SELECT pk, ck, price FROM %s WHERE tag = 1 ORDER BY price ASC LIMIT 3",
            "SELECT pk, ck, price FROM %s WHERE tag = 99 ORDER BY price ASC LIMIT 3",
            "SELECT pk, ck FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 4",
            "SELECT pk, ck, v FROM %s ORDER BY v ANN OF [1.0, 0.0] LIMIT 4"
        };

        for (String query : queries)
        {
            DatabaseDescriptor.setTrieReadPathEnabled(false);
            List<com.datastax.driver.core.Row> expected = executeNet(query).all();
            assertTrue("Expected rows for " + query, !expected.isEmpty());

            DatabaseDescriptor.setTrieReadPathEnabled(true);
            List<com.datastax.driver.core.Row> actual = executeNet(query).all();
            assertEquals("Row count mismatch for " + query, expected.size(), actual.size());
            for (int i = 0; i < expected.size(); i++)
                assertEquals("Row " + i + " mismatch for " + query, expected.get(i).toString(), actual.get(i).toString());
        }

        // SAI validations that compare RowFilter columns against IndexContext must still run after mask changes.
        assertInvalidMessage("doesn't index empty values",
                             "SELECT pk, ck FROM %s WHERE price = blobAsInt(0x)");
        assertInvalidMessage(IndexContext.MULTIPLE_HINTS_WITH_ORDER_BY_ERROR_MESSAGE,
                             "SELECT pk, ck FROM %s WHERE tag = 1 ORDER BY price ASC LIMIT 3 WITH included_indexes = {" + priceIdx + ',' + tagIdx + '}');
    }

    /// Local trie range, filtered SAI range, and top-k reads fail while the table is not ready to serve data.
    @Test
    public void testLocalReadsRefusedWhenTableNotReady() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, meta text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(meta) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 6; i++)
        {
            double angle = Math.toRadians(6 * i);
            execute("INSERT INTO %s (pk, ck, v, meta) VALUES (?, ?, ?, ?)",
                    i % 3, i, vector((float) Math.cos(angle), (float) Math.sin(angle)), "m" + i);
        }
        flush();

        DatabaseDescriptor.setTrieReadPathEnabled(true);
        DatabaseDescriptor.setTrieNativeProtocolEnabled(true);

        String plainRange = "SELECT pk, ck, meta FROM %s LIMIT 5";
        String filteredRange = "SELECT pk, ck, meta FROM %s WHERE meta = 'm0'";
        String topKRange = ANN;
        String topKSingle = "SELECT pk, ck, meta FROM %s WHERE pk = 0 ORDER BY v ANN OF [1.0, 0.0] LIMIT 2";

        assertEquals(5, executeNet(plainRange).all().size());
        assertEquals(1, executeNet(filteredRange).all().size());
        assertEquals(5, executeNet(topKRange).all().size());
        assertEquals(2, executeNet(topKSingle).all().size());

        QueryState nonTrieState = new QueryState(ClientState.forExternalCalls(new InetSocketAddress("127.0.0.1", 9042)));
        notReadyTables = Set.of(KEYSPACE + '.' + currentTable(), "system.local", "system.peers");
        try
        {
            assertFalse(getCurrentColumnFamilyStore().isReadyToServeData());
            assertFalse(Keyspace.open("system").getColumnFamilyStore("local").isReadyToServeData());
            assertFalse(Keyspace.open("system").getColumnFamilyStore("peers").isReadyToServeData());

            for (String query : Arrays.asList(plainRange, filteredRange, topKRange))
            {
                assertThrows(ReadFailureException.class, () -> executeCql(trieState(), query, PageSize.NONE, null));
                assertThrows(ReadFailureException.class, () -> executeCql(nonTrieState, query, PageSize.NONE, null));
                assertThrows(ReadFailureException.class, () -> execute(query));
            }
            assertThrows(ReadFailureException.class, () -> {
                SinglePartitionReadCommand cmd = (SinglePartitionReadCommand) readCommand(topKSingle);
                try (TrieReadResult res = TrieCoordinatorExecutor.tryExecuteSinglePartition(cmd, ConsistencyLevel.ONE, Dispatcher.RequestTime.forImmediateExecution()))
                {
                    assertNotNull(res);
                }
            });
            assertThrows(IsBootstrappingException.class, () -> executeCql(trieState(), topKSingle, PageSize.NONE, null));

            // Local system tables remain readable while not ready.
            assertEquals(1, execute("SELECT cluster_name FROM system.local WHERE key = 'local'").size());
            assertNotNull(execute("SELECT * FROM system.peers"));
        }
        finally
        {
            notReadyTables = Collections.emptySet();
        }
        assertTrue(getCurrentColumnFamilyStore().isReadyToServeData());
        assertEquals(5, executeNet(topKRange).all().size());
    }
}
