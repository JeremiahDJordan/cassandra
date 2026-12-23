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

import java.util.regex.Pattern;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.assertj.core.api.Assertions.assertThat;

public class InfoTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void testNetworkCache()
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("info");
        tool.assertOnCleanExit();

        String capacity = FileUtils.stringifyFileSize(BufferPools.forNetworking().memoryUsageThreshold());
        assertThat(tool.getStdout()).containsPattern("Network Cache +: size .+, overflow size: .+, capacity " + Pattern.quote(capacity));
    }
}
