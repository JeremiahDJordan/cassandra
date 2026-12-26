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

package org.apache.cassandra.service.accord.api;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import org.apache.cassandra.config.DatabaseDescriptor;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.service.accord.AccordTestUtils.txnId;
import static org.junit.Assert.assertTrue;

public class AccordWaitStrategiesTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * The id of a sync point is already as old as the lag when it is proposed, and the wait counts from the id
     */
    @Test
    public void testSyncPointsAreNotRecoveredAtOnce()
    {
        for (Txn.Kind kind : new Txn.Kind[]{ Txn.Kind.ExclusiveSyncPoint, Txn.Kind.VisibilitySyncPoint })
        {
            TxnId txnId = txnId(1, 1, 1, kind, Routable.Domain.Range);
            long wait = AccordWaitStrategies.recover(txnId).computeWait(1, SECONDS);
            assertTrue(kind + " " + wait, wait > DatabaseDescriptor.getAccordScheduleDurabilityTxnIdLag(SECONDS));
        }
    }
}
