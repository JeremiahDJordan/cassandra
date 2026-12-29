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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/**
 * NOT CONTAINS queries of a memtable whose keys are all before those of an SSTable, until a write during the query.
 */
@RunWith(Parameterized.class)
public class NotContainsConcurrentWriteTest extends SAITester
{
    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "memtable={0}")
    public static List<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ "skiplist" }, new Object[]{ "trie" });
    }

    @Test
    public void testWriteDuringFirstPage()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>) WITH memtable = '" + memtable + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(m)) USING 'StorageAttachedIndex'");
        disableCompaction();

        List<DecoratedKey> keys = new ArrayList<>();
        for (int k = 0; k < 4; k++)
            keys.add(getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(k)));
        Collections.sort(keys);
        insert(keys.get(1));
        insert(keys.get(2));
        flush();
        insert(keys.get(0));

        SelectStatement select = (SelectStatement) QueryProcessor.prepareInternal(formatQuery("SELECT k FROM %s WHERE m NOT CONTAINS KEY 'a'")).statement;
        QueryPager pager = select.getPager(select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds()),
                                           QueryOptions.forInternalCalls(ConsistencyLevel.LOCAL_ONE, Collections.emptyList()),
                                           ClientState.forInternalCalls());
        List<DecoratedKey> read = new ArrayList<>();
        boolean isFirstPage = true;
        while (!pager.isExhausted())
        {
            try (ReadExecutionController controller = pager.executionController();
                 PartitionIterator page = pager.fetchPageInternal(PageSize.inRows(2), controller))
            {
                if (isFirstPage)
                    insert(keys.get(3));
                isFirstPage = false;
                while (page.hasNext())
                {
                    try (RowIterator partition = page.next())
                    {
                        read.add(partition.partitionKey());
                        partition.next();
                    }
                }
            }
        }
        assertEquals(keys, read);
    }

    private void insert(DecoratedKey key)
    {
        execute("INSERT INTO %s (k, m) VALUES (?, {'b': '1'})", Int32Type.instance.compose(key.getKey()));
    }
}
