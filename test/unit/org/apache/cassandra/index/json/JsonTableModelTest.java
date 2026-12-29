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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import com.datastax.driver.core.Row;

import org.apache.cassandra.index.json.JsonTableModel.Query;
import org.apache.cassandra.index.json.JsonTableModel.Write;

import static org.junit.Assert.assertTrue;

/**
 * Compares the model with a table that has no index.
 */
public class JsonTableModelTest extends JsonCQLTester
{
    @Test
    public void testRowsAreThoseOfTheTable()
    {
        for (int seed = 0; seed < 5; seed++)
        {
            createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
            Random random = new Random(seed);
            RandomJsonTable writes = new RandomJsonTable(random, 40);
            JsonTableModel model = new JsonTableModel();
            for (int i = 0; i < 400; i++)
            {
                Write write = writes.write();
                execute(write.cql, write.values);
                model.apply(write);
                if (random.nextInt(100) == 0)
                    flush();
            }

            List<JsonTableModel.Row> scanned = new ArrayList<>();
            for (Row row : executeNet("SELECT id, doc, note FROM %s"))
                if (row.getString(1) != null || row.getString(2) != null)
                    scanned.add(new JsonTableModel.Row(row.getString(0), row.getString(1), row.getString(2)));
            int found = 0;
            for (int i = 0; i < 200; i++)
            {
                Query query = writes.query();
                List<JsonTableModel.Row> expected = JsonTableModel.select(scanned, query);
                JsonTableModel.assertSameRows("seed " + seed + ", " + query, expected, model.select(query));
                found += expected.isEmpty() ? 0 : 1;
            }
            assertTrue("Only " + found + " of 200 queries find a row", found > 100);
        }
    }
}
