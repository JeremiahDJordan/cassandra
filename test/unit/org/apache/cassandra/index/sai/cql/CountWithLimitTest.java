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

import java.util.Arrays;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_COUNT_PUSHDOWN;
import static org.junit.Assert.assertEquals;

/**
 * The LIMIT of a count is for the rows of the result, and a page size for those that are read.
 */
public class CountWithLimitTest extends SAITester
{
    private static final String COUNT = "SELECT count(*) FROM %s WHERE ";

    private StorageCompatibilityMode mode;

    @Before
    public void setVersion()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void restoreVersion()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testPagesGroupsAndLimits() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, n int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s (n) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 4; pk++)
        {
            for (int ck = 0; ck <= pk; ck++)
                execute("INSERT INTO %s (pk, ck, n) VALUES (?, ?, 1)", pk, ck);
        }
        // the files have the counts only if they are wanted when they are written
        try (WithProperties pushdown = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, true))
        {
            flush();
        }
        List<Object[]> groups = Arrays.asList(getRows(execute("SELECT pk, count(*) FROM %s WHERE n = 1 GROUP BY pk")));
        assertEquals(4, groups.size());
        for (boolean isPushed : new boolean[]{ true, false })
        {
            try (WithProperties pushdown = new WithProperties().set(SAI_ENABLE_COUNT_PUSHDOWN, isPushed))
            {
                long before = countsFromIndex();
                int counts = 0;
                for (String limit : new String[]{ "", " LIMIT 1", " LIMIT 3", " LIMIT 100" })
                {
                    assertRows(execute(COUNT + "n = 1" + limit), row(10L));
                    for (int pageSize : new int[]{ 1, 3, 100 })
                        assertEquals(10L, executeNetWithPaging(COUNT + "n = 1" + limit, pageSize).one().getLong(0));
                    counts += 4;
                }
                assertEquals(before + (isPushed ? counts : 0), countsFromIndex());

                for (int limit = 1; limit <= 5; limit++)
                {
                    Object[][] first = groups.subList(0, Math.min(limit, 4)).toArray(new Object[0][]);
                    assertRows(execute("SELECT pk, count(*) FROM %s WHERE n = 1 GROUP BY pk LIMIT " + limit), first);
                    for (int pageSize : new int[]{ 1, 3, 100 })
                        assertEquals(first.length, executeNetWithPaging("SELECT pk, count(*) FROM %s WHERE n = 1 GROUP BY pk LIMIT " + limit, pageSize).all().size());
                }
                assertInvalidMessage("PER PARTITION LIMIT is not allowed with aggregate queries.", COUNT + "n = 1 PER PARTITION LIMIT 1");
                assertInvalidMessage("PER PARTITION LIMIT is not allowed with aggregate queries.", COUNT + "n = 1 PER PARTITION LIMIT 1 LIMIT 1");
                assertEquals(before + (isPushed ? counts : 0), countsFromIndex());
            }
        }
    }

    private long countsFromIndex()
    {
        TableQueryMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics();
        return ((TableQueryMetrics.PerTableAll) metrics.perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)).totalCountPushdowns.getCount();
    }
}
