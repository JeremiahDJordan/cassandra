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
package org.apache.cassandra.schema;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Sends it's current schema state in form of mutations in response to the remote node's request.
 * Such a request is made when one of the nodes, by means of Gossip, detects schema disagreement in the ring. Before
 * the first epoch, it is answered as DataStax 5.0 answers it (see {@link GossipSchemaCoordinator}).
 * @deprecated See CEP-21
 */
@Deprecated(since = "CEP-21")
public final class SchemaPullVerbHandler implements IVerbHandler<NoPayload>
{
    public static final SchemaPullVerbHandler instance = new SchemaPullVerbHandler();

    /** The key under which the DSE modes count the schema pulls answered with no schema. */
    public static final String SCHEMA_PULL_WITHOUT_SCHEMA = "schema pull (answered with no schema)";

    private static final Logger logger = LoggerFactory.getLogger(SchemaPullVerbHandler.class);

    public void doVerb(Message<NoPayload> message)
    {
        if (GossipSchemaCoordinator.isGossipMode(ClusterMetadata.current()))
        {
            if (GossipSchemaCoordinator.exchangesSchemaWith(message.from()))
                MessagingService.instance().send(message.responseWith(GossipSchemaCoordinator.instance().schemaMutations()), message.from());
            else if (DseCompat.enabled())
                answerWithoutSchema(message);
            else
                logger.info("Ignoring schema pull request from {}, a node this node exchanges no schema with", message.from());
        }
        else
            logger.warn("Ignoring gossip schema pull request from {}: this node is no longer in gossip mode", message.from());
    }

    /**
     * In a DSE mode, answers a DSE node with no schema (counted), as DSE merges the schema it pulls and would keep a
     * table it doesn't know after a rollback, and any other node with a failure, so that it retries.
     */
    private static void answerWithoutSchema(Message<NoPayload> message)
    {
        if (!DseDialectVersions.isPre40(MessagingService.instance().versions, message.from()))
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.INFO, 10, TimeUnit.MINUTES,
                             "Answering with a failure the schema pulls of peers not at a messaging version this node " +
                             "exchanges schema with (first: {})", message.from());
            MessagingService.instance().respondWithFailure(RequestFailureReason.UNKNOWN, message);
            return;
        }
        DseCompatRefusals.refused(SCHEMA_PULL_WITHOUT_SCHEMA);
        NoSpamLogger.log(logger, NoSpamLogger.Level.INFO, 10, TimeUnit.MINUTES,
                         "Answering with no schema the schema pulls of DSE nodes (first: {}): in the DSE modes no " +
                         "schema crosses between this node and DSE nodes", message.from());
        MessagingService.instance().send(message.responseWith(Collections.<Mutation>emptyList()), message.from());
    }
}
