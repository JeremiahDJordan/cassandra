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
package org.apache.cassandra.service;

import java.util.Collections;
import java.util.HashMap;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class ApacheUpgradePathRecordTest extends CQLTester
{
    @Test
    public void testRecordRemovedInNoneAtGossipStart()
    {
        File record = new File(DatabaseDescriptor.getMetadataDirectory(), ApacheUpgradePath.FILE);
        FileUtils.write(record, Collections.singletonList(StorageCompatibilityMode.CASSANDRA_4.name()));

        // a start in NONE that stops before gossip starts leaves the record, so the node can start in CASSANDRA_4 again
        ApacheUpgradePath.instance.initialize();
        assertThat(record.exists()).isTrue();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
        assertThat(record.exists()).isFalse();
    }
}
