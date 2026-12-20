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

package org.apache.cassandra.tools.nodetool;

import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class CompatStatusTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void helpIsListed()
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("help", "compatstatus");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).contains("compatstatus").contains("compatibility");
    }

    @Test
    public void printsTheModeTheDsePeersAndTheRefusals()
    {
        DseCompatRefusalsCounters.clear();
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
        tool.assertOnCleanExit();
        // outside the DSE 6 mode no DSE peer is listed
        assertThat(tool.getStdout().split("\\R"))
        .containsExactly("Storage compatibility mode   : " + DatabaseDescriptor.getStorageCompatibilityMode().name(),
                         "DSE peers                    : 0",
                         "Requests refused (upgrade)   : 0");
    }

    @Test
    public void printsTheRefusalsByReason()
    {
        DseCompatRefusalsCounters.clear();
        try
        {
            ToolRunner.ToolResult none = ToolRunner.invokeNodetool("compatstatus");
            none.assertOnCleanExit();
            assertThat(none.getStdout()).contains("Requests refused (upgrade)   : 0");

            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("read with an index hint");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
            assertThat(lines).contains("Requests refused (upgrade)   : 3");
            assertThat(lines).contains(String.format("  %-45s %d", "read with an index hint", 1));
            assertThat(lines).contains(String.format("  %-45s %d", "verb PING_REQ to a DSE 6 peer", 2));
        }
        finally
        {
            DseCompatRefusalsCounters.clear();
        }
    }

    @Test
    public void printsTheRefusalsInDse6Mode()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        StorageCompatibilityMode storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseCompatRefusalsCounters.clear();
        try
        {
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("schema change");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            String out = tool.getStdout();
            assertThat(out).contains("Storage compatibility mode   : DSE_6_8");
            assertThat(out).contains("Requests refused (upgrade)   : 3");
            assertThat(out).containsPattern("repair +2");
            assertThat(out).containsPattern("schema change +1");
        }
        finally
        {
            DseCompatRefusalsCounters.clear();
            DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        }
    }
}
