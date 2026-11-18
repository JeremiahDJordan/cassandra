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

import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates the checksums of the per-SSTable components that Apache Cassandra 5.0 wrote (test/data/legacy-sai/apache-aa,
 * written by Apache cassandra-5.0 at fb7f1b7aee).
 */
public class ApachePerSSTableComponentsTest extends ApacheIndexTester
{
    @Test
    public void testChecksumValidation() throws Throwable
    {
        createTable(WIDE);
        disableCompaction();
        loadApacheSSTables("wide");

        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            IndexComponents.ForRead perSSTable = IndexDescriptor.load(sstable, Set.of()).perSSTableComponents();
            assertThat(perSSTable.isValid(false)).isTrue();
            // Apache uses CRC32C (CASSANDRA-18836)
            assertThat(perSSTable.isValid(true)).isTrue();

            // flip a byte in the middle of a component: the header and footer still validate, the checksum doesn't
            flipMiddleByte(perSSTable.get(IndexComponentType.ROW_TO_TOKEN).file());
            assertThat(perSSTable.isValid(false)).isTrue();
            assertThat(perSSTable.isValid(true)).isFalse();
        }
    }
}
