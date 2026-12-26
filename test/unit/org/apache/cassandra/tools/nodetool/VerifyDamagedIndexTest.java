/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tools.nodetool;

import java.io.IOException;
import java.nio.file.Files;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tools.ToolRunner;

import static org.assertj.core.api.Assertions.assertThat;

public class VerifyDamagedIndexTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void testDamagedIndex() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        SSTableReader sstable = flushRepairedSSTable();
        damage(sstable, index);

        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("verify", "--force", "--rsc", KEYSPACE, currentTable());
        assertThat(tool.getExitCode()).as(tool.getStderr()).isEqualTo(2);
        assertThat(tool.getStderr()).contains("index " + index, "nodetool rebuild_index");
        assertThat(sstable.isRepaired()).isTrue();

        ToolRunner.invokeNodetool("rebuild_index", KEYSPACE, currentTable(), index).assertOnCleanExit();
        ToolRunner.invokeNodetool("verify", "--force", KEYSPACE, currentTable()).assertOnCleanExit();
    }

    @Test
    public void testDamagedDataAndIndex() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        SSTableReader sstable = flushRepairedSSTable();
        damage(sstable, index);
        Files.writeString(sstable.descriptor.fileFor(Components.DIGEST).toPath(), "1");

        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("verify", "--force", "--rsc", KEYSPACE, currentTable());
        assertThat(tool.getExitCode()).as(tool.getStderr()).isEqualTo(2);
        assertThat(tool.getStderr()).contains("integrity check (digest) failed");
        assertThat(sstable.isRepaired()).isFalse();
    }

    private SSTableReader flushRepairedSSTable() throws IOException
    {
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();
        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        sstable.descriptor.getMetadataSerializer().mutateRepairMetadata(sstable.descriptor, 1, null, false);
        sstable.reloadSSTableMetadata();
        return sstable;
    }

    private static void damage(SSTableReader sstable, String index) throws IOException
    {
        File[] files = sstable.descriptor.directory.tryList(file -> file.name().endsWith(index + "+Meta.db"));
        assertThat(files).hasSize(1);
        Files.write(files[0].toPath(), new byte[3]);
    }
}
