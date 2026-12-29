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

import java.util.concurrent.Callable;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.FixedValue;

import static net.bytebuddy.matcher.ElementMatchers.named;

public class AccordFailedApplyTest extends AccordFailedApplyTestBase
{
    // node 3 fails to apply writes to a new table until its first restart
    private static void breakFirstStart(ClassLoader cl, ThreadGroup group, int num, int generation)
    {
        if (num != 3 || generation != 0)
            return;
        try
        {
            Class<?> type = Class.forName("org.apache.cassandra.service.accord.serializers.TableMetadatas$WithUnknown", false, AccordFailedApplyTest.class.getClassLoader());
            new ByteBuddy().rebase(type)
                           .method(named("deserialize"))
                           .intercept(FixedValue.nullValue())
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }
        catch (ClassNotFoundException e)
        {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testCase() throws Throwable
    {
        initializer = AccordFailedApplyTest::breakFirstStart;
        run(cluster -> {
            damaged(cluster);
            cluster.get(3).shutdown().get();
            long begin = System.nanoTime();
            boolean done = finished(start(cluster.get(3)), begin, 200, "start with the fixed build");
            await(cluster, "after it", "SELECT * FROM ks.tbl", 10, 20);
            stopHere(done);
            org.junit.Assert.assertEquals(10, count(cluster.get(3), "SELECT * FROM ks.tbl"));
        });
    }
}
