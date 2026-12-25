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

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class SavedKeyCacheTest extends TestBaseImpl
{
    private static final int KEYS = 100;

    /**
     * Sequential sstable identifiers start again after a truncate and a restart, so a saved key cache can name an sstable
     * that has the identifier of the one whose positions were saved.
     */
    @Test
    public void testSSTableIdentifierUsedAgain() throws Throwable
    {
        try (WithProperties properties = new WithProperties(SSTableFormat.FORMAT_DEFAULT_PROP, "big");
             Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.set("key_cache_size_in_mb", 50L)
                                                                       .set("enable_uuid_sstable_identifiers", false))
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v text)"));
            for (int k = 0; k < KEYS; k++)
                node.executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), k, "old" + k);
            node.flush(KEYSPACE);
            for (int k = 0; k < KEYS; k++)
                assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = ?"), k), row("old" + k));
            node.runOnInstance(() -> FBUtilities.waitOnFuture(CacheService.instance.keyCache.submitWrite(Integer.MAX_VALUE)));

            node.runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t").truncateBlocking());
            restart(node);
            for (int k = 1; k < KEYS; k += 2)
                node.executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), k, "new" + k);
            node.flush(KEYSPACE);
            restart(node);

            for (int k = 0; k < KEYS; k++)
            {
                Object[][] rows = node.executeInternal(withKeyspace("SELECT k, v FROM %s.t WHERE k = ?"), k);
                if (k % 2 == 0)
                    assertRows(rows);
                else
                    assertRows(rows, row(k, "new" + k));
            }
        }
    }

    private static void restart(IInvokableInstance node) throws Throwable
    {
        node.shutdown().get();
        node.startup();
        node.runOnInstance(() -> CacheService.instance.keyCache.loadSaved());
    }
}
