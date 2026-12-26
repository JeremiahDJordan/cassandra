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

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

import static org.apache.cassandra.tools.ToolRunner.ToolResult;
import static org.apache.cassandra.tools.ToolRunner.invokeNodetool;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@code nodetool setindexbuildthroughput} and {@code nodetool getindexbuildthroughput}.
 */
public class SetGetIndexBuildThroughputTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @After
    public void resetThroughput()
    {
        invokeNodetool("setindexbuildthroughput", "0").assertOnCleanExit();
    }

    @Test
    public void testDefault()
    {
        assertGetThroughput(0);
    }

    @Test
    public void testSetGet()
    {
        assertSetGetValidThroughput(7);
        assertSetGetValidThroughput(Integer.MAX_VALUE - 1);
        assertSetGetValidThroughput(0);
    }

    @Test
    public void testInvalid()
    {
        assertSetInvalidThroughput(String.valueOf(Integer.MAX_VALUE), "index_build_throughput: 2147483647 is too large");
        assertSetInvalidThroughput("value", "index_build_throughput: can not convert \"value\" to a Integer");
    }

    private static void assertSetGetValidThroughput(int throughput)
    {
        ToolResult tool = invokeNodetool("setindexbuildthroughput", String.valueOf(throughput));
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).isEmpty();

        assertGetThroughput(throughput);
    }

    private static void assertSetInvalidThroughput(String throughput, String expectedErrorMessage)
    {
        ToolResult tool = invokeNodetool("setindexbuildthroughput", throughput);
        assertThat(tool.getExitCode()).isNotEqualTo(0);
        assertThat(tool.getStdout() + tool.getStderr()).contains(expectedErrorMessage);
    }

    private static void assertGetThroughput(double expected)
    {
        ToolResult tool = invokeNodetool("getindexbuildthroughput");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).contains("Current index build throughput: " + expected + " MiB/s");
    }
}
