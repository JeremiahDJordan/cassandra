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

package org.apache.cassandra.index.sai.plan;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;

import static org.junit.Assert.assertEquals;

public class MemtableWithoutMatchesTest extends SAITester
{
    @Test
    public void testIteratorOfMemtableIsLeftOut() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, t text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");

        // two SSTables whose tokens don't overlap, and a memtable with other values that has the last keys
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 40; pk++)
            keys.add(getCurrentColumnFamilyStore().getPartitioner().decorateKey(Int32Type.instance.decompose(pk)));
        keys.sort(Comparator.naturalOrder());
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 1, 'a')", Int32Type.instance.compose(keys.get(i).getKey()));
            if (i % 10 == 9)
                flush();
        }
        for (int i = 20; i < 40; i++)
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 2, 'b')", Int32Type.instance.compose(keys.get(i).getKey()));

        for (String filter : new String[]{ "v = 1", "v < 2", "t = 'a'" })
            assertKeys(filter, keys.get(19), 20);
        assertKeys("v >= 1", null, 40);
    }

    /**
     * @param last the last key that the iterator can have, if it is known before the search goes on
     */
    private void assertKeys(String filter, DecoratedKey last, int count) throws Exception
    {
        ReadCommand command = parseReadCommand("SELECT pk FROM %s WHERE " + filter);
        QueryController controller = new QueryController(getCurrentColumnFamilyStore(), command, Version.current(KEYSPACE).onDiskFormat().indexFeatureSet(), new QueryContext(), null);
        try (KeyRangeIterator iterator = (KeyRangeIterator) controller.buildIterator(controller.buildPlan()))
        {
            if (last != null)
                assertEquals(filter, last.getToken(), iterator.getMaximum().token());
            int found = 0;
            while (iterator.hasNext())
            {
                iterator.next();
                found++;
            }
            assertEquals(filter, count, found);
        }
        finally
        {
            controller.finish();
        }
    }
}
