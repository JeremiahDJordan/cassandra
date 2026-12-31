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
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.search.SlowRows;
import org.apache.cassandra.inject.Injections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The same with a table that is taken for a slow one, whose rows are read together.
 */
public class JsonIndexSlowTest extends JsonIndexTester
{
    @Before
    public void takeTablesForSlowOnes() throws Throwable
    {
        SlowRows.inject();
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    @Test
    public void testRandomWritesAndQueries()
    {
        checkRandomWritesAndQueries();
    }

    @Test
    public void testRowsWithoutAnOrder() throws Throwable
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
        for (int i = 0; i < 400; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"kind\": " + i % 4 + '}');
        flush();
        // the index still has these as rows of the first kind
        for (int i = 0; i < 80; i += 4)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"kind\": 5}");

        SlowRows.injectWithDelay();
        String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"kind\": 0}}')";
        List<String> all = ids(query);
        assertThat(all).hasSize(80);
        assertThat(new TreeSet<>(all)).hasSize(80);
        assertThat(all).allMatch(id -> Integer.parseInt(id.substring(1)) % 4 == 0 && Integer.parseInt(id.substring(1)) >= 80);
        for (int limit : new int[]{ 1, 10, 79, 80, 81 })
        {
            SlowRows.forget();
            assertThat(ids(query + " LIMIT " + limit)).isEqualTo(all.subList(0, Math.min(limit, 80)));
            if (limit > 1)
                assertThat(SlowRows.most()).isGreaterThan(1);
            assertThat(SlowRows.count()).isBetween(Math.min(limit, 80), 100);
        }
        assertThat(execute("SELECT COUNT(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"kind\": 0}}')").one().getLong("count")).isEqualTo(80);
    }

    private List<String> ids(String query)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query))
            ids.add(row.getString("id"));
        return ids;
    }
}
