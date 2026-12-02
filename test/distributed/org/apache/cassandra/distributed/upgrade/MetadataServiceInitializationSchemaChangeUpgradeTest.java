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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.NodeToolResult;

import static org.awaitility.Awaitility.await;

/**
 * Schema changes on every node along the initialization of the metadata service of a cluster upgraded from DataStax
 * 5.0.
 */
public class MetadataServiceInitializationSchemaChangeUpgradeTest extends MetadataServiceInitializationTestBase
{
    /**
     * Schema changes made on every node, all along the initialization: it either succeeds or fails asking to pause
     * them, and every acknowledged change is there afterwards; with the changes paused, it succeeds.
     */
    @Test
    public void testSchemaChangesDuringInitialization() throws Throwable
    {
        try (UpgradeableCluster cluster = initializationCluster())
        {
            List<String> created = Collections.synchronizedList(new ArrayList<>());
            AtomicBoolean stop = new AtomicBoolean();
            AtomicBoolean paused = new AtomicBoolean();
            AtomicInteger inFlight = new AtomicInteger();
            List<CompletableFuture<Void>> loops = new ArrayList<>();
            ExecutorService executor = Executors.newFixedThreadPool(3);
            for (int n = 1; n <= 3; n++)
            {
                int node = n;
                loops.add(CompletableFuture.runAsync(() -> {
                    for (int i = 0; !stop.get(); i++)
                    {
                        if (paused.get())
                        {
                            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
                            continue;
                        }
                        inFlight.incrementAndGet();
                        try
                        {
                            // paused since the check above
                            if (paused.get())
                                continue;
                            String table = "loop_" + node + '_' + i;
                            execute(cluster, node, "CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY)");
                            created.add(table);
                        }
                        catch (RuntimeException e)
                        {
                            // only the retryable error of a change that waited out the initialization
                            if (!String.valueOf(e.getMessage()).contains("retry the change"))
                                throw e;
                        }
                        finally
                        {
                            inFlight.decrementAndGet();
                        }
                    }
                }, executor));
            }
            try
            {
                await().atMost(1, TimeUnit.MINUTES).until(() -> !created.isEmpty() || loops.stream().anyMatch(CompletableFuture::isDone));
                NodeToolResult first = cluster.get(1).nodetoolResult("cms", "initialize");
                if (first.getRc() != 0)
                {
                    first.asserts().errorContains("pause schema changes");
                    // as the error asks: changes paused, including those still waiting for the fence, and the schema agreed
                    paused.set(true);
                    await().atMost(1, TimeUnit.MINUTES).until(() -> inFlight.get() == 0);
                    awaitSchemaAgreement(cluster);
                    cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
                }
            }
            finally
            {
                stop.set(true);
                try
                {
                    CompletableFuture.allOf(loops.toArray(new CompletableFuture[0])).get(1, TimeUnit.MINUTES);
                }
                finally
                {
                    executor.shutdownNow();
                }
            }
            for (int n = 1; n <= 3; n++)
                awaitInitialized(cluster.get(n));
            assertTables(cluster, new ArrayList<>(created));
        }
    }
}
