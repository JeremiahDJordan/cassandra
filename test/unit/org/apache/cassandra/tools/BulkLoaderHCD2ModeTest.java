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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import com.datastax.driver.core.exceptions.NoHostAvailableException;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tools.ToolRunner.ToolResult;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class BulkLoaderHCD2ModeTest extends OfflineToolUtils
{
    /**
     * sstableloader with a --conf-path file in HCD_2 writes the versions of HCD_2, big "oa", and takes the file's
     * stream_entire_sstables, as for HCD_1.
     */
    @Test(expected = NoHostAvailableException.class)
    public void testHCD2ModeOfConfiguration() throws Throwable
    {
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        Path hcd2 = Files.createTempFile("cassandra", ".yaml");
        hcd2.toFile().deleteOnExit();
        Files.write(hcd2, (new String(Files.readAllBytes(config.toPath()), StandardCharsets.UTF_8) + "\nstorage_compatibility_mode: HCD_2\nstream_entire_sstables: false\n")
                          .replace("stream_entire_sstables: true\n", "")
                          .getBytes(StandardCharsets.UTF_8));
        ToolResult tool = ToolRunner.invokeClass(BulkLoader.class,
                                                 "-d",
                                                 "127.9.9.1:9041",
                                                 "-f",
                                                 hcd2.toString(),
                                                 OfflineToolUtils.sstableDirName("legacy_sstables", "legacy_ma_simple"));
        assertEquals(-1, tool.getExitCode());
        assertEquals(StorageCompatibilityMode.HCD_2, DatabaseDescriptor.getStorageCompatibilityModeForWrites());
        assertEquals("oa", BigFormat.getInstance().getLatestVersion().version);
        assertFalse(DatabaseDescriptor.streamEntireSSTables());
        if (!CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.isPresent())
            assertEquals("da", BtiFormat.getInstance().getLatestVersion().version);
        throw tool.getException().getCause().getCause().getCause();
    }
}
