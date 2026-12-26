/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Commit log replay after the sstables of one table were added to another table of the same node
 */
public class ReplayWithForeignSSTablesTest extends TestBaseImpl
{
    @Test
    public void testImport() throws Throwable
    {
        testReplay((cluster, dir) -> cluster.get(1).nodetoolResult("import", KEYSPACE, "target", dir.getAbsolutePath()).asserts().success());
    }

    @Test
    public void testImportWithCopyData() throws Throwable
    {
        testReplay((cluster, dir) -> {
            Map<String, Long> before = files(dir);
            cluster.get(1).nodetoolResult("import", "--copy-data", "--keep-level", "--keep-repaired", KEYSPACE, "target", dir.getAbsolutePath())
                   .asserts().success();
            assertEquals(before, files(dir));
        });
    }

    @Test
    public void testBulkLoad() throws Throwable
    {
        testReplay((cluster, dir) -> {
            String path = dir.getAbsolutePath();
            cluster.get(1).runOnInstance(() -> StorageService.instance.bulkLoad(path));
        });
    }

    private interface Load
    {
        void accept(Cluster cluster, File dir) throws Throwable;
    }

    private static void testReplay(Load load) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).withDataDirCount(1).withConfig(c -> c.with(GOSSIP, NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.source (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.target (k int PRIMARY KEY, v int)"));

            // the write to the target isn't flushed, and lies between two flushed writes to the source in the commit log
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.source (k, v) VALUES (1, 1)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.target (k, v) VALUES (0, 0)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.source (k, v) VALUES (2, 2)"));
            cluster.get(1).nodetoolResult("flush", KEYSPACE, "source").asserts().success();

            load.accept(cluster, copySSTables(cluster));
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k, v FROM %s.target")), row(1, 1), row(0, 0), row(2, 2));

            cluster.get(1).shutdown(false).get();
            cluster.get(1).startup();
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k, v FROM %s.target")), row(1, 1), row(0, 0), row(2, 2));
        }
    }

    private static File copySSTables(Cluster cluster)
    {
        String source = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("source")
                                                                    .getDirectories().getDirectoryForNewSSTables().getAbsolutePath());
        // the bulk load takes the keyspace and the table from the path
        File dir = new File(new File(new File(source).getParentFile().getParentFile().getParentFile(), "copy/" + KEYSPACE), "target");
        dir.mkdirs();
        for (File file : new File(source).listFiles(File::isFile))
            FileUtils.copyWithConfirm(file, new File(dir, file.getName()));
        return dir;
    }

    private static Map<String, Long> files(File dir)
    {
        Map<String, Long> lengths = new HashMap<>();
        for (File file : dir.listFiles())
            lengths.put(file.getName(), file.length());
        return lengths;
    }
}
