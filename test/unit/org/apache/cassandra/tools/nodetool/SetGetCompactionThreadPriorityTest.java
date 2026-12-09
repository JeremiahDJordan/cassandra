/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.CompactionManager;

import static org.apache.cassandra.tools.ToolRunner.ToolResult;
import static org.apache.cassandra.tools.ToolRunner.invokeNodetool;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@code nodetool setcompactionthreadpriority} and {@code nodetool getcompactionthreadpriority}, on a node
 * started with {@code compaction_low_thread_priority_enabled: false}.
 */
public class SetGetCompactionThreadPriorityTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setCompactionLowThreadPriorityEnabled(false);
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Before
    public void setUpJmx() throws Exception
    {
        startJMXServer();
    }

    @Test
    public void testSetGetThreadPriority() throws Throwable
    {
        assertGetThreadPriority("normal");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();
        compact();
        assertThat(compactionThreadPriorities()).containsOnly(Thread.NORM_PRIORITY);

        assertSetThreadPriority("low", "low");
        assertGetThreadPriority("low");
        assertThat(DatabaseDescriptor.isCompactionLowThreadPriorityEnabled()).isTrue();
        assertThat(compactionThreadPriorities()).containsOnly(Thread.MIN_PRIORITY);

        // "normal", followed by how many running threads are still at low priority where the raise can't take effect
        for (ToolResult tool : Arrays.asList(invokeNodetool("setcompactionthreadpriority", "normal"),
                                             invokeNodetool("getcompactionthreadpriority")))
        {
            tool.assertOnCleanExit();
            assertThat(tool.getStdout()).startsWith("Compaction thread priority: normal");
        }
        assertThat(DatabaseDescriptor.isCompactionLowThreadPriorityEnabled()).isFalse();
        assertThat(compactionThreadPriorities()).containsOnly(Thread.NORM_PRIORITY);
    }

    @Test
    public void testInvalidThreadPriority()
    {
        ToolResult tool = invokeNodetool("setcompactionthreadpriority", "high");
        assertThat(tool.getExitCode()).isEqualTo(1);
        assertThat(tool.getStdout()).contains("priority must be low or normal: high");

        tool = invokeNodetool("setcompactionthreadpriority");
        assertThat(tool.getExitCode()).isEqualTo(1);
        assertThat(tool.getStdout()).contains("Required parameters are missing: priority");
    }

    private static List<Integer> compactionThreadPriorities()
    {
        return Thread.getAllStackTraces().keySet().stream()
                     .filter(thread -> thread.getThreadGroup() != null && CompactionManager.isCompactor(thread))
                     .map(Thread::getPriority)
                     .collect(Collectors.toList());
    }

    private static void assertSetThreadPriority(String priority, String expected)
    {
        ToolResult tool = invokeNodetool("setcompactionthreadpriority", priority);
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).isEqualTo("Compaction thread priority: " + expected + System.lineSeparator());
    }

    private static void assertGetThreadPriority(String expected)
    {
        ToolResult tool = invokeNodetool("getcompactionthreadpriority");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).isEqualTo("Compaction thread priority: " + expected + System.lineSeparator());
    }
}
