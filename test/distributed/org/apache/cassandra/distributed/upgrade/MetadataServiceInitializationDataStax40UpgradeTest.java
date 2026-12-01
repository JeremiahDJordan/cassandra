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

import org.junit.Test;

/**
 * The initialization of the metadata service along the upgrade procedure from DataStax 4.0.
 */
public class MetadataServiceInitializationDataStax40UpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * The same from DataStax 4.0, whose dtest jar is in the directory named by
     * {@code cassandra.test.datastax_40_dtest_jar_dir}, through HCD_1; the schema changes made while DataStax 4.0 nodes
     * remain reach every node once the roll ends.
     */
    @Test
    public void testInitializationAlongTheUpgradeFromDataStax40() throws Throwable
    {
        initializeAlongTheUpgrade(dataStax40Version());
    }
}
