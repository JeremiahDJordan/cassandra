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

package org.apache.cassandra.index.sai.disk.apache;

import org.junit.After;
import org.junit.Before;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs its tests in storage_compatibility_mode CASSANDRA_5, where SAI indexes are written in Apache Cassandra 5.0's format.
 */
public abstract class Cassandra5ModeIndexTester extends ApacheIndexTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void enterCassandra5Mode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_5);
    }

    @After
    public void leaveCassandra5Mode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    protected void assertWrittenInApacheFormat(String... indexes)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(cfs.getLiveSSTables()).isNotEmpty();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexDescriptor descriptor = group.descriptorFor(sstable);
            assertThat(descriptor.perSSTableComponents().version()).isEqualTo(Version.APACHE_AA);
            assertThat(descriptor.perSSTableComponents().isValid(true)).isTrue();
            for (String index : indexes)
            {
                IndexComponents.ForRead components = descriptor.perIndexComponents(((StorageAttachedIndex) cfs.indexManager.getIndexByName(index)).getIndexContext());
                assertThat(components.version()).isEqualTo(Version.APACHE_AA);
                assertThat(components.isComplete()).isTrue();
                assertThat(components.isValid(true)).isTrue();
            }
        }
    }
}
