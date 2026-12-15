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

package org.apache.cassandra.distributed.upgrade;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tools.BulkLoader;
import org.apache.cassandra.tools.ToolRunner;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class Apache50BulkLoaderTest extends ApacheMixedClusterTestBase
{
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void testBigTableWithAndWithoutIndex() throws Throwable
    {
        Version apache = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(1, config -> config.set("sstable", Map.of("selected_format", "big")), apache))
        {
            Path config = temporary.newFile().toPath();
            Files.writeString(config, "storage_compatibility_mode: CASSANDRA_5\n");
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            IUpgradeableInstance node = cluster.get(1);
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 2)"));
            node.flush(KEYSPACE);
            Path input = temporary.newFolder(KEYSPACE, "tbl").toPath();
            for (File dir : ClusterUtils.getDataDirectories(node))
            {
                File ks = new File(dir, KEYSPACE);
                if (!ks.exists())
                    continue;
                for (File table : ks.listUnchecked(file -> file.name().startsWith("tbl-")))
                    for (File file : table.listUnchecked(File::isFile))
                        Files.copy(file.toPath(), input.resolve(file.name()));
            }
            node.executeInternal(withKeyspace("TRUNCATE %s.tbl"));
            assertThat(load(node, input, config)).containsPattern("Total files transferred\\s*:\\s*[2-9]");
            assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1")), row(2));

            node.executeInternal(withKeyspace("TRUNCATE %s.tbl"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.tbl(v) USING 'sai'"));
            assertThat(load(node, input, config)).containsPattern("Total files transferred\\s*:\\s*1\\s");
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE v = 2")), row(1));
        }
    }

    private static String load(IUpgradeableInstance node, Path input, Path config)
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeClass(BulkLoader.class,
                                                            "--nodes", node.config().broadcastAddress().getHostString(),
                                                            "--port", node.config().get("native_transport_port").toString(),
                                                            "--storage-port", node.config().get("storage_port").toString(),
                                                            "--conf-path", config.toString(), input.toString());
        tool.assertOnCleanExit();
        return tool.getStdout();
    }
}
