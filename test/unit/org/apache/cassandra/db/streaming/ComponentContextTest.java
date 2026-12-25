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

package org.apache.cassandra.db.streaming;

import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

public class ComponentContextTest
{
    private static final String KEYSPACE = "ComponentContextTest";
    private static final String CF_STANDARD = "Standard1";

    private static SSTableReader sstable;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD));

        ColumnFamilyStore store = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD);
        CompactionManager.instance.disableAutoCompaction();
        for (int j = 0; j < 10; j++)
        {
            new RowUpdateBuilder(store.metadata(), j, String.valueOf(j))
            .clustering("0")
            .add("val", ByteBufferUtil.EMPTY_BYTE_BUFFER)
            .build()
            .applyUnsafe();
        }
        Util.flush(store);
        CompactionManager.instance.performMaximal(store, false);

        sstable = store.getLiveSSTables().iterator().next();
    }

    @Test
    public void unregisteredComponentIsNotStreamed()
    {
        List<Component> announced = ComponentManifest.create(sstable).components();
        // unregistering leaves the file
        sstable.unregisterComponents(Collections.singleton(Components.DIGEST), Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).getTracker());
        try
        {
            assertTrue(sstable.descriptor.fileFor(Components.DIGEST).exists());
            assertThatThrownBy(() -> ComponentContext.create(sstable, announced)).isInstanceOf(IllegalStateException.class)
                                                                                 .hasMessageContaining("no longer has it");
        }
        finally
        {
            sstable.registerComponents(Collections.singleton(Components.DIGEST), Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).getTracker());
        }
    }
}
