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

package org.apache.cassandra.distributed.test;

import java.lang.reflect.Field;
import java.util.Queue;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A drain in storage_compatibility_mode DSE_6_8 retries the sstable deletions that failed and waits for them, so that a
 * node going back to DSE leaves no transaction log; a drain in HCD_1 doesn't.
 */
public class DseModeDrainTest extends TestBaseImpl
{
    @Test
    public void testDrainRetriesFailedDeletions() throws Throwable
    {
        assertThat(drainWithFailedDeletion("DSE_6_8")).isFalse();
        assertThat(drainWithFailedDeletion("HCD_1")).isTrue();
    }

    // whether a deletion that failed before the drain is still to be done after it
    private static boolean drainWithFailedDeletion(String mode) throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", mode))
                                      .start())
        {
            IInvokableInstance instance = cluster.get(1);
            instance.runOnInstance(() -> {
                File pending = new File(DatabaseDescriptor.getAllDataFileLocations()[0], "pending-deletion");
                pending.createFileIfNotExists();
                failedDeletions().add(() -> {
                    // held until mutations stop or for ten seconds, then done only if mutations haven't stopped
                    long deadline = nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (!Stage.areMutationExecutorsTerminated() && nanoTime() < deadline)
                        Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
                    if (!Stage.areMutationExecutorsTerminated())
                        pending.delete();
                });
            });
            instance.nodetoolResult("drain").asserts().success();
            boolean pending = instance.callOnInstance(() -> new File(DatabaseDescriptor.getAllDataFileLocations()[0], "pending-deletion").exists());
            instance.shutdown().get();
            return pending;
        }
    }

    @SuppressWarnings("unchecked")
    private static Queue<Runnable> failedDeletions()
    {
        try
        {
            Field field = Class.forName("org.apache.cassandra.db.lifecycle.LogTransaction").getDeclaredField("failedDeletions");
            field.setAccessible(true);
            return (Queue<Runnable>) field.get(null);
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError(e);
        }
    }
}
