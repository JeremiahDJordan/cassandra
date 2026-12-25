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

package org.apache.cassandra.distributed.test.sai;

import java.util.Arrays;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.utils.FBUtilities;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.waitForIndexQueryableOnFirstNode;

public class IndexStatusPropagationTest extends IndexAvailabilityTester
{
    @Test
    public void verifyIndexStatusPropagation() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start()))
        {
            verifyIndexStatusPropagation(cluster);        }
    }

    @Test
    public void verifyIndexStatusPropagationMixedPatchVersion() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .withInstanceInitializer(MixedPatchVersionHelper::setVersions)
                                           .start()))
        {
            verifyIndexStatusPropagation(cluster);
        }
    }

    @Test
    public void verifyIndexStatusPropagationMixedMajorVersion() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .withInstanceInitializer(MixedMajorVersionHelper::setVersions)
                                           .start()))
        {
            verifyIndexStatusPropagation(cluster);
        }
    }

    private void verifyIndexStatusPropagation(Cluster cluster)
    {
        String ks1 = "ks1";
        String ks2 = "ks2";
        String ks3 = "ks3";
        String cf1 = "cf1";
        String index1 = "cf1_idx1";
        String index2 = "cf1_idx2";

        keyspaces = Arrays.asList(ks1, ks2, ks3);
        indexesPerKs = Arrays.asList(index1, index2);

        // create 1 tables per keyspace, 2 indexes per table. all indexes are queryable
        for (String ks : keyspaces)
        {
            cluster.schemaChange(String.format(CREATE_KEYSPACE, ks, 2));
            cluster.schemaChange(String.format(CREATE_TABLE, ks, cf1));
            cluster.schemaChange(String.format(CREATE_INDEX, index1, ks, cf1, "v1"));
            cluster.schemaChange(String.format(CREATE_INDEX, index2, ks, cf1, "v2"));
            waitForIndexQueryableOnFirstNode(cluster, ks);
            cluster.forEach(node -> {
                expectedNodeIndexQueryability.put(NodeIndex.create(ks, index1, node), Index.Status.BUILD_SUCCEEDED);
                expectedNodeIndexQueryability.put(NodeIndex.create(ks, index2, node), Index.Status.BUILD_SUCCEEDED);
            });
        }

        // mark ks1 index1 as non-queryable on node1
        markIndexNonQueryable(cluster.get(1), ks1, cf1, index1);
        // on node2, it observes that node1 ks1.index1 is not queryable
        waitForIndexingStatus(cluster.get(2), ks1, index1, cluster.get(1), Index.Status.BUILD_FAILED);
        // other indexes or keyspaces should not be affected
        assertIndexingStatus(cluster);

        // mark ks2 index2 as non-queryable on node2
        markIndexNonQueryable(cluster.get(2), ks2, cf1, index2);
        // on node1, it observes that node2 ks2.index2 is not queryable
        waitForIndexingStatus(cluster.get(1), ks2, index2, cluster.get(2), Index.Status.BUILD_FAILED);
        // other indexes or keyspaces should not be affected
        assertIndexingStatus(cluster);

        // mark ks1 index1 as queryable on node1
        markIndexQueryable(cluster.get(1), ks1, cf1, index1);
        // on node2, it observes that node1 ks1.index1 is queryable
        waitForIndexingStatus(cluster.get(2), ks1, index1, cluster.get(1), Index.Status.BUILD_SUCCEEDED);
        // other indexes or keyspaces should not be affected
        assertIndexingStatus(cluster);

        // mark ks2 index2 as indexing on node1
        markIndexBuilding(cluster.get(1), ks2, cf1, index2);
        // on node2, it observes that node1 ks2.index2 is not queryable
        waitForIndexingStatus(cluster.get(2), ks2, index2, cluster.get(1), Index.Status.FULL_REBUILD_STARTED);
        // other indexes or keyspaces should not be affected
        assertIndexingStatus(cluster);

        // drop ks1, ks1 index1/index2 should be non queryable on all nodes
        cluster.schemaChange("DROP KEYSPACE " + ks1);
        expectedNodeIndexQueryability.keySet().forEach(k -> {
            if (k.keyspace.equals(ks1))
                expectedNodeIndexQueryability.put(k, Index.Status.UNKNOWN);
        });
        assertIndexingStatus(cluster);

        // drop ks2 index2, there should be no ks2 index2 status on all node
        cluster.schemaChange("DROP INDEX " + ks2 + '.' + index2);
        expectedNodeIndexQueryability.keySet().forEach(k -> {
            if (k.keyspace.equals(ks2) && k.index.equals(index2))
                expectedNodeIndexQueryability.put(k, Index.Status.UNKNOWN);
        });
        assertIndexingStatus(cluster);

        // drop ks3 cf1, there should be no ks3 index1/index2 status
        cluster.schemaChange("DROP TABLE " + ks3 + '.' + cf1);
        expectedNodeIndexQueryability.keySet().forEach(k -> {
            if (k.keyspace.equals(ks3))
                expectedNodeIndexQueryability.put(k, Index.Status.UNKNOWN);
        });
        assertIndexingStatus(cluster);
    }

    @Test
    public void indexStatusChangedWhileGossipDisabledIsGossipedOnEnable() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start()))
        {
            String cf = "cf1";
            String index = "cf1_idx1";
            cluster.schemaChange(String.format(CREATE_TABLE, KEYSPACE, cf));
            cluster.schemaChange(String.format(CREATE_INDEX, index, KEYSPACE, cf, "v1"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            cluster.forEach(node -> expectedNodeIndexQueryability.put(NodeIndex.create(KEYSPACE, index, node), Index.Status.BUILD_SUCCEEDED));

            cluster.get(2).nodetoolResult("disablegossip").asserts().success();
            markIndexNonQueryable(cluster.get(2), KEYSPACE, cf, index);
            cluster.get(2).nodetoolResult("enablegossip").asserts().success();

            // peers observe that node 2's index is not queryable
            for (IInvokableInstance node : cluster.get(1, 3))
                waitForIndexingStatus(node, KEYSPACE, index, cluster.get(2), Index.Status.BUILD_FAILED);
            assertIndexingStatus(cluster, KEYSPACE, index);
        }
    }

    @SuppressWarnings("DataFlowIssue")
    public static class MixedMajorVersionHelper
    {
        @SuppressWarnings({ "unused", "resource" })
        static void setVersions(ClassLoader loader, int node)
        {
            if (node == 1)
                new ByteBuddy().rebase(FBUtilities.class)
                               .method(named("getReleaseVersionString"))
                               .intercept(MethodDelegation.to(MixedMajorVersionHelper.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static String getReleaseVersionString()
        {
            return "4.1.0";
        }
    }

    public static class MixedPatchVersionHelper
    {
        @SuppressWarnings({ "unused", "resource" })
        static void setVersions(ClassLoader loader, int node)
        {
            if (node == 1)
                new ByteBuddy().rebase(FBUtilities.class)
                               .method(named("getReleaseVersionString"))
                               .intercept(MethodDelegation.to(MixedPatchVersionHelper.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static String getReleaseVersionString()
        {
            return "5.0.2";
        }
    }
}
