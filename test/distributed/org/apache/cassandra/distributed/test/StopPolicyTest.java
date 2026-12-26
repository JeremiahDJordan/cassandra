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

package org.apache.cassandra.distributed.test;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.utils.JVMStabilityInspector;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.junit.Assert.assertFalse;

public class StopPolicyTest extends TestBaseImpl
{
    /**
     * Gossip can't be stopped if the node isn't in the normal state, as after a drain.
     */
    @Test
    public void testFailuresOfDrainedNode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(GOSSIP)
                                                             .set("commit_failure_policy", "stop")
                                                             .set("disk_failure_policy", "stop"))
                                           .start()))
        {
            cluster.get(1).nodetoolResult("drain").asserts().success();
            cluster.get(1).runOnInstance(() -> {
                FSWriteError error = new FSWriteError(new IOException("Failed write"), "file");
                assertFalse(CommitLog.handleCommitError("Failed to sync", error));
                JVMStabilityInspector.inspectThrowable(error);
            });
        }
    }
}
