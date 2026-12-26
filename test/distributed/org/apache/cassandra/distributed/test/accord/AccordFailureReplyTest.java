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

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import accord.api.RoutingKey;
import accord.local.BootstrapReason;
import accord.local.Node;
import accord.messages.Callback;
import accord.messages.CheckStatus;
import accord.messages.CheckStatus.CheckStatusReply;
import accord.messages.CheckStatus.IncludeInfo;
import accord.primitives.Routable.Domain;
import accord.primitives.RoutingKeys;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters.Filter;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.net.Verb.ACCORD_GET_MAX_CONFLICT_REQ;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordFailureReplyTest extends TestBaseImpl
{
    /**
     * A replica that refuses a request answers with a failure. The coordinator has to hear of it before the request expires.
     */
    @Test
    public void testRefusedRequest() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.expire_txn", "60s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            Util.spinUntilTrue(() -> ask(cluster).equals("reply"), 60);

            // node 3 refuses all requests until it knows the max conflict
            Filter refusing = cluster.filters().verbs(ACCORD_GET_MAX_CONFLICT_REQ.id).from(3).drop();
            Future<?> rebootstrap = cluster.get(3).asyncRunsOnInstance(() -> getBlocking(((AccordService) AccordService.instance()).rebootstrap(BootstrapReason.LOG_INCOMPLETE, true))).call();
            Util.spinUntilTrue(() -> !ask(cluster).equals("reply"), 60);
            assertEquals("failure", ask(cluster));

            refusing.off();
            rebootstrap.get(5, TimeUnit.MINUTES);
        }
    }

    /**
     * What node 1 hears if it asks node 3 for the status of a transaction
     */
    static String ask(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> {
            Node node = ((AccordService) AccordService.instance()).node();
            TableMetadata table = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metadata();
            RoutingKey key = new TokenKey(table.id, table.partitioner.getToken(Int32Type.instance.decompose(1)));
            TxnId txnId = new TxnId(node.epoch(), node.uniqueNow(), Txn.Kind.Write, Domain.Key, node.id());
            AsyncPromise<String> result = new AsyncPromise<>();
            node.send(new Node.Id(3), new CheckStatus(txnId, RoutingKeys.of(key), txnId.epoch(), IncludeInfo.All, null), node.someExecutor(), new Callback<CheckStatusReply>()
            {
                @Override
                public void onSuccess(Node.Id from, CheckStatusReply reply)
                {
                    result.trySuccess("reply");
                }

                @Override
                public void onFailure(Node.Id from, Throwable failure)
                {
                    result.trySuccess("failure");
                }

                @Override
                public boolean onCallbackFailure(Node.Id from, Throwable failure)
                {
                    return result.tryFailure(failure);
                }
            }, null);
            return result.awaitUninterruptibly(20, TimeUnit.SECONDS) ? result.getNow() : "nothing";
        });
    }
}
