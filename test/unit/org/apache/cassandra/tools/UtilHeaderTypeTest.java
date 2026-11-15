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
package org.apache.cassandra.tools;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The types {@link Util#metadataFromSSTable} reads from sstable headers.
 */
public class UtilHeaderTypeTest extends CQLTester
{
    /**
     * A node that opens an sstable after a non-frozen UDT column is dropped records the column as a multi-cell tuple in
     * the headers it writes, which must stay complex for the other columns to be read.
     */
    @Test
    public void testDroppedNonFrozenUdt() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (x int, y text)");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, u " + udt + ", z int)");
        disableCompaction();
        execute("INSERT INTO %s (pk, a, u, z) VALUES (0, 1, {x: 1, y: 'one'}, 10)");
        flush();
        execute("ALTER TABLE %s DROP u");
        execute("INSERT INTO %s (pk, a, z) VALUES (1, 2, 20)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        // reopen the sstables with the schema after the drop, as a restart does
        cfs.clearUnsafe();
        cfs.loadNewSSTables();
        cfs.forceMajorCompaction();

        assertThat(cfs.getLiveSSTables()).hasSize(1);
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        TableMetadata metadata = Util.metadataFromSSTable(sstable.descriptor);
        ColumnMetadata u = metadata.getColumn(UTF8Type.instance.decompose("u"));
        assertThat(u.type.isTuple()).isTrue();
        assertThat(u.isComplex()).isTrue();
    }
}
