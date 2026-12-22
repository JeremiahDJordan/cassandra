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
import java.net.InetSocketAddress;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_BBFAILHELPER_ENABLED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.impl.DistributedTestSnitch.toCassandraInetAddressAndPort;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopAbrupt;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FailingTruncationTest extends TestBaseImpl
{
    @Test
    public void testFailingTruncation() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withInstanceInitializer(BBFailHelper::install)
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> "truncateBlocking".equals(t.getMessage()));
            TEST_BBFAILHELPER_ENABLED.setBoolean(true);
            cluster.schemaChange("create table " + KEYSPACE + ".tbl (id int primary key, t int)");
            try
            {
                cluster.coordinator(1).execute("TRUNCATE " + KEYSPACE + ".tbl", ConsistencyLevel.ALL);
                fail("Truncate should fail on node 2");
            }
            catch (Exception e)
            {
                assertTrue(e.getMessage().contains("Truncate failed on replica /127.0.0.2"));
            }
        }
    }

    /**
     * A node that starts while another one is down never sees that one alive.
     */
    @Test
    public void testTruncateOnNodeStartedWhileAnotherIsDown() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withTokenSupplier(evenlyDistributedTokens(3))
                                           .withNodeIdTopology(singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(config -> config.with(GOSSIP, NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, t int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, t) VALUES (1, 1)"), ConsistencyLevel.ALL);

            InetSocketAddress node2 = cluster.get(2).broadcastAddress();
            stopAbrupt(cluster, cluster.get(2));
            IInvokableInstance node3 = cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", false));
            node3.startup(cluster);
            node3.runOnInstance(() -> {
                InetAddressAndPort endpoint = toCassandraInetAddressAndPort(node2);
                Util.spinAssertEquals(true, () -> StorageService.instance.getTokenMetadata().isMember(endpoint) &&
                                                  Schema.instance.getTableMetadata(KEYSPACE, "tbl") != null, 120);
            });

            assertThatThrownBy(() -> cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL))
            .hasMessageContaining("Cannot achieve consistency level ALL");
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT id, t FROM %s.tbl")), row(1, 1));

            cluster.get(2).startup();
            node3.runOnInstance(() -> {
                InetAddressAndPort endpoint = toCassandraInetAddressAndPort(node2);
                Util.spinAssertEquals(true, () -> FailureDetector.instance.isAlive(endpoint), 60);
            });
            cluster.coordinator(3).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            for (int node = 1; node <= 3; node++)
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT id, t FROM %s.tbl")));
        }
    }

    public static class BBFailHelper
    {

        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber == 2)
            {
                new ByteBuddy().redefine(ColumnFamilyStore.class)
                               .method(named("truncateBlocking"))
                               .intercept(MethodDelegation.to(BBFailHelper.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        public static void truncateBlocking()
        {
            if (TEST_BBFAILHELPER_ENABLED.getBoolean())
                throw new RuntimeException("truncateBlocking");
        }
    }
}
