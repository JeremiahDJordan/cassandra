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
package org.apache.cassandra.config;

import java.nio.file.Files;

import org.junit.Test;

import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.config.YamlConfigurationLoaderTest.load;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class UnsafeDaemonInitializationTest
{
    @Test
    public void testDiskSizeGuardrailWithNewDataDirectory() throws Exception
    {
        File dataDirectory = new File(Files.createTempDirectory("unsafe-init").resolve("data"));
        Config config = load("cassandra.yaml");
        config.data_file_directories = new String[]{ dataDirectory.path() };
        config.data_disk_usage_max_disk_size = new DataStorageSpec.LongBytesBound("1MiB");

        DatabaseDescriptor.unsafeDaemonInitialization(() -> config);

        assertTrue(dataDirectory.isDirectory());
        assertEquals(config.data_disk_usage_max_disk_size, DatabaseDescriptor.getGuardrailsConfig().getDataDiskUsageMaxDiskSize());
    }
}
