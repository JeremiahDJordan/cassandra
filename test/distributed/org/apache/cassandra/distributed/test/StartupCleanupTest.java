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

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StartupCleanupTest extends TestBaseImpl
{
    @Test
    public void testTemporaryFilesOfLocalSystemKeyspacesAreRemoved() throws Throwable
    {
        Map<String, String> tables = Map.of("system", "local", "system_schema", "tables");
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            Map<String, File> leftovers = new HashMap<>();
            for (Map.Entry<String, String> entry : tables.entrySet())
            {
                String keyspace = entry.getKey();
                String table = entry.getValue();
                cluster.get(1).flush(keyspace);
                String directory = cluster.get(1).callOnInstance(() -> Keyspace.open(keyspace).getColumnFamilyStore(table).getLiveSSTables().iterator().next().descriptor.directory.absolutePath());
                File leftover = new File(directory, "leftover" + Descriptor.TMP_EXT);
                assertTrue(leftover.createFileIfNotExists());
                leftovers.put(keyspace, leftover);
            }

            cluster.get(1).shutdown().get();
            cluster.get(1).startup();
            leftovers.forEach((keyspace, leftover) -> assertFalse(keyspace, leftover.exists()));
        }
    }
}
