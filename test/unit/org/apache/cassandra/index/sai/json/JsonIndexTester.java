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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import org.junit.After;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomJsonTable;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared setup and helpers for single-node JSON index tests.
 */
public abstract class JsonIndexTester extends JsonCQLTester
{
    protected static final int[] PAGE_SIZES = { 1, 3, 7, 20, 5000 };

    protected String index;
    private Multimap<InetAddressAndPort, Token> tokensBefore;

    @After
    public void restoreTokens()
    {
        if (tokensBefore == null)
            return;
        StorageService.instance.getTokenMetadata().clearUnsafe();
        StorageService.instance.getTokenMetadata().updateNormalTokens(tokensBefore);
        tokensBefore = null;
    }

    /**
     * Gives the ring other tokens until the end of the test.
     *
     * @param others the tokens of another node
     */
    protected void setTokens(long ofThisNode, long... others) throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        if (tokensBefore == null)
        {
            tokensBefore = HashMultimap.create();
            tokens.getNormalAndBootstrappingTokenToEndpointMap().forEach((token, node) -> tokensBefore.put(node, token));
        }
        tokens.clearUnsafe();
        tokens.updateNormalToken(new Murmur3Partitioner.LongToken(ofThisNode), FBUtilities.getBroadcastAddressAndPort());
        for (long token : others)
            tokens.updateNormalToken(new Murmur3Partitioner.LongToken(token), InetAddressAndPort.getByName("127.0.0.2"));
    }

    protected long tokenOf(int id)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id)).getToken().getLongValue();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    protected String indexOptions()
    {
        return "{}";
    }

    protected void createTableWithIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        createJsonIndex();
    }

    protected void createJsonIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + indexOptions());
    }

    protected List<Row> select(Query query, int pageSize)
    {
        List<Row> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows(query.cql(index), pageSize))
            rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
        return rows;
    }

    protected List<String> ids(String filter, SortOrder sort)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : select(new Query(filter, sort, 0), 5000))
            ids.add(row.id);
        return ids;
    }

    protected void insert(String id, String doc)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
    }

    protected static SortOrder by(String path, boolean isDescending)
    {
        return new SortOrder(path, isDescending);
    }

    protected void checkRandomWritesAndQueries()
    {
        for (long seed = 0; seed < 6; seed++)
            runRandom(seed);
    }

    private void runRandom(long seed)
    {
        JsonTableModel model = createTableForRandomQueries(seed % 3 == 0);
        createJsonIndex();
        Random random = new Random(seed);
        RandomJsonTable table = new RandomJsonTable(random, 5 + random.nextInt(60));
        for (int round = 0; round < 12; round++)
        {
            for (int i = random.nextInt(60); i > 0; i--)
            {
                Write write = table.write();
                execute(write.cql, write.values);
                model.apply(write);
            }
            boolean expires = round == 6;
            if (expires)
            {
                Write write = table.expiringWrite(1);
                execute(write.cql, write.values);
                model.apply(write);
            }
            int step = random.nextInt(10);
            if (step < 5)
                flush();
            else if (step == 5)
                compact();
            if (expires)
                sleepUninterruptibly(2, TimeUnit.SECONDS);
            for (int i = 0; i < 12; i++)
            {
                Query query = i == 0 && seed % 3 == 0
                              ? new Query("{\"price\": {\"$gt\": " + random.nextInt(5) + "}}", by("price", random.nextBoolean()), 0)
                              : table.query();
                int pageSize = PAGE_SIZES[random.nextInt(PAGE_SIZES.length)];
                JsonTableModel.assertSameRows("seed " + seed + ", round " + round + ", pages of " + pageSize + ", " + query,
                                              model.select(query), select(query, pageSize));
            }
        }
    }

    protected void checkCompactionMakesTheSegmentOfTheRows() throws Exception
    {
        for (int seed = 0; seed < 5; seed++)
        {
            createTableWithIndex();
            Random random = new Random(seed);
            RandomJsonTable table = new RandomJsonTable(random, 300);
            for (int sstable = 0; sstable < 5; sstable++)
            {
                for (int i = 0; i < 200; i++)
                {
                    Write write = table.write();
                    execute(write.cql, write.values);
                }
                flush();
                assertSameSegmentsWhenRebuilt("seed " + seed + ", flush " + sstable);
            }
            compact();
            assertSameSegmentsWhenRebuilt("seed " + seed + ", compaction");
        }
    }

    protected void assertSameSegmentsWhenRebuilt(String message) throws Exception
    {
        TreeMap<String, byte[]> before = segments();
        assertThat(before).as(message).isNotEmpty();
        String name = getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next().getIndexMetadata().name;
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(name));
        TreeMap<String, byte[]> after = segments();
        assertThat(after.keySet()).as(message).isEqualTo(before.keySet());
        for (String file : before.keySet())
            assertThat(Arrays.equals(before.get(file), after.get(file))).as(message + ", " + file).isTrue();
    }

    protected TreeMap<String, byte[]> segments()
    {
        TreeMap<String, byte[]> files = new TreeMap<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (Component component : sstable.components())
            {
                // the names of two builds differ by their generations
                if (component.name().startsWith("SAI+"))
                    files.put(sstable.descriptor.id + component.name().substring(component.name().lastIndexOf('+')), bytes(sstable.descriptor.fileFor(component)));
            }
        }
        return files;
    }

    protected byte[] bytes(File file)
    {
        try
        {
            return Files.readAllBytes(file.toPath());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
