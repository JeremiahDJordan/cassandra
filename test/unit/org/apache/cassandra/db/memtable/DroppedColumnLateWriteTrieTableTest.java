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


package org.apache.cassandra.db.memtable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import com.google.common.collect.Iterables;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/** {@link DroppedColumnLateWriteTest} with trie sstables. */
@RunWith(Parameterized.class)
public class DroppedColumnLateWriteTrieTableTest extends DroppedColumnLateWriteTest
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());
    private static SSTableFormat<?, ?> savedFormat;

    @Parameterized.Parameters(name = "memtable={0}, kind={1}")
    public static Collection<Object[]> parameters()
    {
        List<Object[]> parameters = new ArrayList<>();
        for (String memtable : new String[]{ "skiplist", "trie" })
            for (Kind kind : Kind.values())
                parameters.add(new Object[]{ memtable, kind });
        return parameters;
    }

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void restoreModeAndFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        PROPERTIES.close();
    }

    /**
     * A trie memtable is flushed as it is also if the table has a dropped column: the sstable then has the memtable's
     * column numbers, where the dropped c comes before v. Written row by row, it would have those of the table, as no
     * row has data of c.
     */
    @Test
    public void testDroppedColumnKeepsDirectFlush() throws Throwable
    {
        Assume.assumeTrue(memtable.equals("trie") && kind == Kind.SIMPLE);
        createTableAndDropColumn();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 2)");
        flush();

        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertEquals(1, sstable.header.columns().regulars.size());
        assertArrayEquals(new int[]{ 1 }, sstable.footer().regularIndexes);
        assertRows(execute(SELECT_WITHOUT_DROPPED), row(0, 1, 2, null));
    }
}
