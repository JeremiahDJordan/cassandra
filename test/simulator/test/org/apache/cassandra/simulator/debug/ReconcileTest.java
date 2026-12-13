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

package org.apache.cassandra.simulator.debug;

import org.junit.Assert;
import org.junit.Test;

import static org.apache.cassandra.simulator.debug.Reconcile.NORMALISE_LAMBDA;

public class ReconcileTest
{
    private static String normalise(String event)
    {
        return NORMALISE_LAMBDA.matcher(event).replaceAll("");
    }

    @Test
    public void testNormaliseGeneratedAccessors()
    {
        Assert.assertEquals("j.i.r.GeneratedMethodAccessor.invoke:-1; j.i.r.GeneratedConstructorAccessor.newInstance:-1; " +
                            "j.i.r.GeneratedSerializationConstructorAccessor.newInstance:-1; o.a.c.d.Keyspace.initCf:483",
                            normalise("j.i.r.GeneratedMethodAccessor14.invoke:-1; j.i.r.GeneratedConstructorAccessor3.newInstance:-1; " +
                                      "j.i.r.GeneratedSerializationConstructorAccessor27.newInstance:-1; o.a.c.d.Keyspace.initCf:483"));
        Assert.assertEquals("Allocate 64 for GeneratedMethodAccessor14", normalise("Allocate 64 for GeneratedMethodAccessor14"));
        Assert.assertEquals("o.a.c.u.Throwables.perform:224; o.a.c.d.Keyspace.run", normalise("o.a.c.u.Throwables.perform:224; o.a.c.d.Keyspace$$Lambda$123/0x0000000840abcd00@1f2e3d.run"));
    }
}
