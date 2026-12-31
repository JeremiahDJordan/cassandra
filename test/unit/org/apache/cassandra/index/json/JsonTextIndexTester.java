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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import javax.annotation.Nullable;

import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.JsonTableModel.Write;
import org.apache.cassandra.index.json.RandomTextTable.Query;
import org.apache.cassandra.index.json.search.NarrowSearches;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared setup and helpers for single-node text index tests.
 */
public abstract class JsonTextIndexTester extends JsonCQLTester
{
    private static WithProperties withoutStatistics;

    protected String index;
    /** Of the last {@link #page}. */
    protected byte[] lastState;
    protected List<String> lastWarnings;

    /** The model has the counts of the moment. */
    @BeforeClass
    public static void forgetStatistics()
    {
        withoutStatistics = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0);
    }

    @AfterClass
    public static void keepStatistics()
    {
        withoutStatistics.close();
    }

    /** @return the class of the index, as after {@code USING} */
    protected abstract String indexClass();

    /** To run others than the usual seeds. */
    protected long firstSeed()
    {
        return 0;
    }

    protected void createTableWithIndex(String options)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        createTextIndex(options);
    }

    protected void createTextIndex(String options)
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = " + options);
    }


    protected void createTenants()
    {
        createTableWithIndex("{'text_paths': 'title'}");
        for (int i = 0; i < 150; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "big" + i, "{\"tenant\": \"big\", \"title\": \"shoe" + (char) ('a' + i % 15) + (char) ('a' + i / 15) + " x\"}");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "small" + i, "{\"tenant\": \"small\", \"title\": \"shoezz" + "z".repeat(i) + "\"}");
    }

    protected String select(String expression, int limit)
    {
        return "SELECT id, doc, note FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "')" + (limit == 0 ? "" : " LIMIT " + limit);
    }

    protected List<Row> page(String query, int pageSize, @Nullable byte[] state)
    {
        ClientWarn.State saved = ClientWarn.instance.get();
        ClientWarn.instance.captureWarnings();
        try
        {
            ResultSet result = searchPage(query, PageSize.inRows(pageSize), state);
            List<Row> rows = new ArrayList<>();
            for (UntypedResultSet.Row row : UntypedResultSet.create(result))
                rows.add(new Row(row.getString("id"), row.has("doc") ? row.getString("doc") : null, row.has("note") ? row.getString("note") : null));
            PagingState next = result.metadata.getPagingState();
            lastState = next == null ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT));
            lastWarnings = ClientWarn.instance.getWarnings();
            if (lastWarnings == null)
                lastWarnings = List.of();
            return rows;
        }
        finally
        {
            ClientWarn.instance.set(saved);
        }
    }

    protected List<String> ids(String expression, int limit)
    {
        return idsOfPages(select(expression, limit), 3);
    }

    protected List<String> idsOfPages(String query, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        byte[] state = null;
        do
        {
            for (Row row : page(query, pageSize, state))
                ids.add(row.id);
            state = lastState;
        }
        while (state != null);
        return ids;
    }

    protected void write(JsonTableModel table, Write write)
    {
        execute(write.cql, write.values);
        table.apply(write);
    }

    protected void checkListsAndRowsOfAFilter()
    {
        int compared = 0;
        for (long seed = firstSeed(); seed < firstSeed() + 4; seed++)
        {
            createTableWithIndex(RandomTextTable.INDEX_OPTIONS);
            Random random = new Random(seed);
            RandomTextTable writes = new RandomTextTable(random, 60);
            JsonTableModel table = new JsonTableModel();
            for (int i = 0; i < 200; i++)
            {
                write(table, writes.write());
                if (i % 80 == 0)
                    flush();
            }
            for (int i = 0; i < 60; i++)
            {
                Query query = writes.fewRows();
                int pageSize = 1 + random.nextInt(3);
                List<Object> byRows = pagesAndStates(query, pageSize, 0);
                for (int maxWords : new int[]{ 3, Integer.MAX_VALUE })
                    assertThat(pagesAndStates(query, pageSize, maxWords)).as("seed %s, up to %s words, pages of %s, %s", seed, maxWords, pageSize, query).isEqualTo(byRows);
                compared += byRows.size() > 2 ? 1 : 0;
            }
        }
        assertThat(compared).isGreaterThan(50);
    }

    private List<Object> pagesAndStates(Query query, int pageSize, int maxWords)
    {
        NarrowSearches.maxWords(maxWords);
        try
        {
            List<Object> pages = new ArrayList<>();
            byte[] state = null;
            do
            {
                pages.add(page(query.cql(index), pageSize, state));
                state = lastState;
                pages.add(state == null ? "the end" : ByteBufferUtil.bytesToHex(ByteBuffer.wrap(state)));
            }
            while (state != null);
            return pages;
        }
        finally
        {
            NarrowSearches.reset();
        }
    }
}
