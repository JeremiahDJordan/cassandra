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

package org.apache.cassandra.service.paxos;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.junit.Assert.assertEquals;

public class PaxosRequestCallbackTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    // a local execution that returns no response fails, as a remote replica answers it
    @Test
    public void testExecuteOnSelfWithoutResponseFails()
    {
        Callback callback = new Callback();
        callback.executeOnSelf(1, (parameter, from) -> null);
        assertEquals(RequestFailureReason.UNKNOWN, callback.failure);

        callback = new Callback();
        callback.executeOnSelf(1, (parameter, from) -> null, true);
        assertEquals(RequestFailureReason.UNKNOWN, callback.failure);
    }

    private static class Callback extends PaxosRequestCallback<Integer>
    {
        RequestFailureReason failure;

        @Override
        protected void onResponse(Integer response, InetAddressAndPort from)
        {
            throw new AssertionError("Unexpected response " + response);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason failure)
        {
            assertEquals(getBroadcastAddressAndPort(), from);
            this.failure = failure;
        }
    }
}
