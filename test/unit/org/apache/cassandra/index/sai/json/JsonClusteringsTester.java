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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.json.RandomTenantTable.Docs;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared setup and helpers for single-node clustering JSON index tests.
 */
public abstract class JsonClusteringsTester extends JsonCQLTester
{
    protected static final int[] PAGE_SIZES = { 1, 2, 5, 20, 5000 };
    protected static final String BY_PRICE = "{\"sort\": {\"price\": 1}}";
    protected static final String PRICE_1 = "{\"filter\": {\"price\": 1}}";

    private static WithProperties properties;

    protected String index;

    @BeforeClass
    public static void allowClusterings()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    protected void createTenants()
    {
        createTenants(Docs.TEXTS);
    }

    protected void createTenants(Docs docs)
    {
        createTable("CREATE TABLE %s " + docs.columns());
        disableCompaction();
        createTenantsIndex();
    }

    protected void createTenantsIndex()
    {
        index = createIndex("CREATE CUSTOM INDEX ON %s (body) USING '" + indexClass() + '\'');
    }

    protected List<Row> pages(String query, IntSupplier pageSize)
    {
        List<Row> rows = new ArrayList<>();
        byte[] state = null;
        do
        {
            ResultSet result = executeNet(new SimpleStatement(formatQuery(query)).setFetchSize(pageSize.getAsInt()).setPagingStateUnsafe(state));
            for (int i = result.getAvailableWithoutFetching(); i > 0; i--)
            {
                com.datastax.driver.core.Row row = result.one();
                rows.add(RandomTenantTable.row(row.getString(0), row.getInt(1), row.getString(2), row.getDecimal(3), row.getString(4), row.getString(5)));
            }
            state = result.getExecutionInfo().getPagingStateUnsafe();
        }
        while (state != null);
        return rows;
    }

    protected List<String> notes(String query, int pageSize)
    {
        return pages(query, () -> pageSize).stream().map(row -> row.note).collect(Collectors.toList());
    }

    protected String select(String restriction, String expression)
    {
        return "SELECT note FROM %s WHERE " + restriction + " AND expr(" + index + ", '" + expression + "')";
    }

    protected void checkRandomRowsOfTenants()
    {
        for (int seed = 0; seed < 4; seed++)
            checkRandomRows(seed, Docs.TEXTS);
    }

    protected void checkRandomRowsWithOtherClusterings()
    {
        for (Docs docs : Docs.values())
        {
            if (docs != Docs.TEXTS)
                checkRandomRows(10 + docs.ordinal(), docs);
        }
    }

    protected void checkRandomRows(int seed, Docs docs)
    {
        createTenants(docs);
        Random random = new Random(seed);
        RandomTenantTable table = new RandomTenantTable(random, docs);
        for (int round = 0; round < 10; round++)
        {
            for (int i = random.nextInt(100); i > 0; i--)
                execute(table.write());
            int step = random.nextInt(10);
            if (step < 5)
                flush();
            else if (step == 5)
                compact();
            checkQueries(docs + ", seed " + seed + ", round " + round, table, docs, random);
        }
    }

    protected void checkQueries(String message, RandomTenantTable table, Docs docs, Random random)
    {
        for (int i = 0; i < 20; i++)
        {
            RandomTenantTable.Query query = table.query();
            List<Row> expected = table.select(query);
            JsonTableModel.assertSameRows(message + ", " + query, expected, pages(query.cql(index), () -> PAGE_SIZES[random.nextInt(PAGE_SIZES.length)]));
            if (query.query.limit == 0)
                assertThat(executeNet(query.cql(index).replace(docs.selected(), "COUNT(*)")).one().getLong(0)).as("%s", query).isEqualTo(expected.size());
        }
    }
}
