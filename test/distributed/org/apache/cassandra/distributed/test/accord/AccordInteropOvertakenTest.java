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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.RequestTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.AssertionUtils;

import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AccordInteropOvertakenTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordInteropOvertakenTest.class);

    @BeforeClass
    public static void setupClass() throws IOException
    {
        setupCluster(builder -> builder.withConfig(config -> config.set("accord.recover_txn", "2s")
                                                                   .set("accord.expire_txn", "60s")
                                                                   .set("read_request_timeout", "60s")
                                                                   .set("write_request_timeout", "60s")
                                                                   .set("native_transport_timeout", "90s")), 3);
    }

    @Override
    protected Logger logger()
    {
        return logger;
    }

    /**
     * Another node recovers and applies a conditional update while its coordinator still reads. The client must not take it
     * for an update that wasn't applied.
     */
    @Test
    public void testRecoveryAppliesUpdateBeforeRead() throws Exception
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode='test_interop_read' AND speculative_retry='NEVER'");
        SHARED_CLUSTER.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            List<Runnable> held = new CopyOnWriteArrayList<>();
            SHARED_CLUSTER.filters().outbound().verbs(Verb.ACCORD_INTEROP_STABLE_THEN_READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
                if (to != 1)
                    held.add(() -> SHARED_CLUSTER.get(to).receiveMessage(message));
                return to != 1;
            }).drop();
            Future<Object[][]> update = executor.submit(() -> SHARED_CLUSTER.coordinator(1).execute("UPDATE " + qualifiedAccordTableName + " SET v = 2 WHERE k = 1 IF v = 1", ConsistencyLevel.QUORUM));
            for (IInvokableInstance instance : SHARED_CLUSTER)
                Awaitility.await().atMost(50, TimeUnit.SECONDS).untilAsserted(() -> assertArrayEquals(new Object[][]{ row(2) }, instance.executeInternal("SELECT v FROM " + qualifiedAccordTableName + " WHERE k = 1")));

            SHARED_CLUSTER.filters().reset();
            held.forEach(Runnable::run);
            update.get(1, TimeUnit.MINUTES);
            fail("The read can't succeed");
        }
        catch (ExecutionException e)
        {
            assertTrue(e.toString(), AssertionUtils.isInstanceof(RequestTimeoutException.class).matches(e.getCause()));
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
