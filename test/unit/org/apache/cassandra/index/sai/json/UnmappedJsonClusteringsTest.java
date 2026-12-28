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

package org.apache.cassandra.index.sai.json;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_MAPPED;

/**
 * Reads the files of the index through the chunk cache.
 */
public class UnmappedJsonClusteringsTest extends JsonClusteringsTester
{
    private static WithProperties properties;
    private static Config.DiskAccessMode accessMode;

    @BeforeClass
    public static void readThroughChunkCache()
    {
        properties = new WithProperties().set(JSON_INDEX_MAPPED, false);
        // the files of the words follow it
        accessMode = DatabaseDescriptor.getIndexAccessMode();
        DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
    }

    @AfterClass
    public static void map()
    {
        properties.close();
        DatabaseDescriptor.setIndexAccessMode(accessMode);
    }

    @Test
    public void testRandomRowsOfTenants()
    {
        checkRandomRowsOfTenants();
    }

    @Test
    public void testRandomRowsWithOtherClusterings()
    {
        checkRandomRowsWithOtherClusterings();
    }
}
