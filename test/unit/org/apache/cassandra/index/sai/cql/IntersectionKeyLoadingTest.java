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

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.RowAwarePrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v9.SkinnyPrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v9.WidePrimaryKeyMap;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;

public class IntersectionKeyLoadingTest extends SAITester
{
    private static final int ROWS = 1000;

    private static final Injections.Counter loadedKeys = Injections.newCounter("loadedKeys")
                                                                   .add(InvokePointBuilder.newInvokePoint().onClass(RowAwarePrimaryKeyMap.class).onMethod("supplier"))
                                                                   .add(InvokePointBuilder.newInvokePoint().onClass(SkinnyPrimaryKeyMap.class).onMethod("supplier"))
                                                                   .add(InvokePointBuilder.newInvokePoint().onClass(WidePrimaryKeyMap.class).onMethod("supplier"))
                                                                   .build();

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testWithoutClusteringColumns() throws Throwable
    {
        for (Version version : new Version[]{ Version.EC, Version.GA })
        {
            SAIUtil.setCurrentVersion(version);
            testIntersectionLoadsFewKeys("CREATE TABLE %s (pk int, a int, b int, PRIMARY KEY (pk))", 2);
        }
    }

    @Test
    public void testWithClusteringColumns() throws Throwable
    {
        // earlier versions look a row of another SSTable up by its whole key
        SAIUtil.setCurrentVersion(Version.GA);
        testIntersectionLoadsFewKeys("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck))", 2);
    }

    @Test
    public void testWithStaticColumns() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        testIntersectionLoadsFewKeys("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))", 1);
        testIntersectionLoadsFewKeys("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))", 2);
    }

    private void testIntersectionLoadsFewKeys(String table, int sstables) throws Throwable
    {
        createTable(table);
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        disableCompaction(KEYSPACE);

        // half of the rows match each condition, and two rows match both
        boolean hasClustering = getCurrentColumnFamilyStore().metadata().hasClustering();
        boolean hasStatic = getCurrentColumnFamilyStore().metadata().hasStaticColumns();
        for (int sstable = 0; sstable < sstables; sstable++)
        {
            for (int pk = sstable; pk < ROWS; pk += sstables)
            {
                int a = pk <= ROWS / 2 ? 1 : 0;
                int b = pk >= ROWS / 2 - 1 ? 1 : 0;
                if (!hasClustering)
                    execute("INSERT INTO %s (pk, a, b) VALUES (?, ?, ?)", pk, a, b);
                else if (!hasStatic)
                    execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)", pk, 0, a, b);
                else
                    execute("INSERT INTO %s (pk, ck, s, a, b) VALUES (?, ?, ?, ?, ?)", pk, 0, pk, a, b);
            }
            flush();
        }

        // without the optimizer, which could leave one of the indexes out
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL, 0))
        {
            Injections.inject(loadedKeys);
            loadedKeys.reset();
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE a = 1 AND b = 1"), row(ROWS / 2 - 1), row(ROWS / 2));
        }
        assertThat(loadedKeys.get()).isPositive().isLessThan(ROWS / 10);
    }
}
