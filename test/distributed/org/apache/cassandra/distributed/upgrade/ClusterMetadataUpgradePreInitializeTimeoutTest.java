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

package org.apache.cassandra.distributed.upgrade;

import java.net.URLClassLoader;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.schema.DistributedMetadataLogKeyspace.TABLE_NAME;
import static org.apache.cassandra.schema.SchemaConstants.METADATA_KEYSPACE_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class ClusterMetadataUpgradePreInitializeTimeoutTest extends UpgradeTestBase
{
    @Test
    public void testPreInitializeTimeout() throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                .set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .upgradesToCurrentFrom(v50)
        .withBuilder(builder -> builder.withInstanceInitializer(BBInstaller::install))
        .setup((cluster) -> {})
        .runAfterClusterUpgrade((cluster) -> {
            // the first insert of the pre-initialize entry is applied, but times out
            BBState.timeOutPreInitialize.set(true);
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            assertFalse(BBState.timeOutPreInitialize.get());
            cluster.get(1).nodetoolResult("cms").asserts().success().stdoutContains("Service State: LOCAL");
            assertEquals(Transformation.Kind.PRE_INITIALIZE_CMS.id, kind(cluster.get(1), Epoch.FIRST));
            assertEquals(Transformation.Kind.INITIALIZE_CMS.id, kind(cluster.get(1), Epoch.FIRST.nextEpoch()));
        }).run();
    }

    private static Object kind(IUpgradeableInstance instance, Epoch epoch)
    {
        Object[][] rows = instance.executeInternal("SELECT kind FROM " + METADATA_KEYSPACE_NAME + '.' + TABLE_NAME + " WHERE epoch = ?", epoch.getEpoch());
        assertEquals(1, rows.length);
        return rows[0][0];
    }

    public static class BBInstaller
    {
        public static void install(ClassLoader classLoader, Integer num)
        {
            // only node 1 of this release
            if (num != 1 || ((URLClassLoader) classLoader).findResource("org/apache/cassandra/tcm/ClusterMetadataService.class") == null)
                return;
            new ByteBuddy().rebase(QueryProcessor.class)
                           .method(named("execute").and(takesArguments(String.class, ConsistencyLevel.class, Object[].class)))
                           .intercept(MethodDelegation.to(BBInterceptor.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    @Shared
    public static class BBState
    {
        public static AtomicBoolean timeOutPreInitialize = new AtomicBoolean(false);
    }

    public static class BBInterceptor
    {
        @SuppressWarnings("unused")
        public static UntypedResultSet execute(String query, ConsistencyLevel cl, Object[] values, @SuperCall Callable<UntypedResultSet> zuper) throws Exception
        {
            UntypedResultSet result = zuper.call();
            // the pre-initialize entry is the first insert into the log
            if (query.startsWith("INSERT INTO " + METADATA_KEYSPACE_NAME + '.' + TABLE_NAME) && BBState.timeOutPreInitialize.getAndSet(false))
                throw new CasWriteTimeoutException(WriteType.CAS, cl, 0, 1, 0);
            return result;
        }
    }
}
