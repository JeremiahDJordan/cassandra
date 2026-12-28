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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;

public class PartitionInManySSTablesTest extends SAITester
{
    /**
     * A union of 32 key ranges of one partition. 31 of them begin with a row, and the key scan of the memtable begins
     * with a key that equals all of these. The order is one in which List.sort finds that the comparison isn't
     * transitive.
     */
    @Test
    public void testUnionWithKeyScanOfMemtable()
    {
        createTable("CREATE TABLE %s (k int, c int, a map<text, text>, b map<text, text>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(a)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(b)) USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int c = 0; c <= 30; c++)
        {
            String map = "{'k" + c + "': '1', 'x': '1'}";
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, ?, " + map + ", " + map + ')', c);
            flush();
        }
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 31, {'y': '1'}, {'y': '1'})");

        // the restrictions of a column come together, and the order of the columns isn't defined
        for (String[] columns : new String[][]{ { "a", "b" }, { "b", "a" } })
        {
            List<String> restrictions = new ArrayList<>();
            for (int c = 14; c <= 29; c++)
                restrictions.add(columns[0] + " CONTAINS KEY 'k" + c + '\'');
            restrictions.add(columns[0] + " CONTAINS KEY 'k0'");
            restrictions.add(columns[0] + " CONTAINS KEY 'k30'");
            restrictions.add(columns[0] + " NOT CONTAINS KEY 'x'");
            for (int c = 1; c <= 13; c++)
                restrictions.add(columns[1] + " CONTAINS KEY 'k" + c + '\'');
            assertEquals(32, execute("SELECT c FROM %s WHERE k = 1 AND (" + String.join(" OR ", restrictions) + ')').size());
        }
    }
}
