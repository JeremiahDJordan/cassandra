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

package org.apache.cassandra.db.commitlog;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertTrue;

/**
 * Tests that {@link AbstractCommitLogSegmentManager#stopUnsafe(boolean)} waits for the segment allocator thread to
 * terminate when assertions are disabled.
 */
@RunWith(BMUnitRunner.class)
public class CommitLogSegmentManagerStopUnsafeTest
{
    static
    {
        // runs the segment manager as with -da; only effective before its class is initialized
        CommitLogSegmentManagerStopUnsafeTest.class.getClassLoader()
                                                   .setClassAssertionStatus("org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager", false);
    }

    public static void delayAllocatorShutdown() throws InterruptedException
    {
        Thread.sleep(2000);
    }

    @BeforeClass
    public static void setUp() throws ReflectiveOperationException
    {
        DatabaseDescriptor.daemonInitialization();

        Field assertionsDisabled = AbstractCommitLogSegmentManager.class.getDeclaredField("$assertionsDisabled");
        assertionsDisabled.setAccessible(true);
        assertTrue("Assertions must be disabled for AbstractCommitLogSegmentManager", assertionsDisabled.getBoolean(null));
    }

    @Test
    @BMRule(name = "Delay the allocator thread when it shuts down",
            targetClass = "AbstractCommitLogSegmentManager$AllocatorRunnable",
            targetMethod = "run",
            targetLocation = "AT INVOKE org.apache.cassandra.db.commitlog.AbstractCommitLogSegmentManager.discardAvailableSegment",
            action = "org.apache.cassandra.db.commitlog.CommitLogSegmentManagerStopUnsafeTest.delayAllocatorShutdown()")
    public void testStopUnsafeWaitsForAllocator() throws Throwable
    {
        File directory = new File(Files.createTempDirectory("commitlog-stop-unsafe"));
        try
        {
            CommitLogSegmentManagerStandard manager = new CommitLogSegmentManagerStandard(CommitLog.instance, directory);
            manager.start();
            // with the allocator waiting for the next request, shutdown() doesn't wait for the delay itself
            manager.awaitManagementTasksCompletion();
            manager.stopUnsafe(true);
            assertTrue("stopUnsafe returned before the allocator thread shut down", manager.awaitTermination(0, TimeUnit.NANOSECONDS));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }
}
