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
package org.apache.cassandra.hints;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.Util.dk;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_REWRITING_HINTS_ON_HOST_LEFT;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;

/**
 * The set-up of the {@link HintsService} tests, with a new service for each test.
 */
abstract class HintsServiceTester
{
    protected static final String KEYSPACE = "hints_service_test";
    protected static final String TABLE = "table";
    protected static TableMetadata metadata;
    protected final AtomicBoolean isAlive = new AtomicBoolean(true);
    protected final List<InetAddressAndPort> members = new ArrayList<>();

    @BeforeClass
    public static void defineSchema()
    {
        SKIP_REWRITING_HINTS_ON_HOST_LEFT.setBoolean(true);
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                KeyspaceParams.simple(1),
                SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
    }

    @AfterClass
    public static void tearDown()
    {
        System.clearProperty(SKIP_REWRITING_HINTS_ON_HOST_LEFT.getKey());
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
        members.forEach(StorageService.instance.getTokenMetadata()::removeEndpoint);
        members.clear();
    }

    @Before
    public void reinstanciateService() throws Throwable
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();

        // Hint service has to know the endpoint version to be able to send the hints. Otherwise,
        // it wouldn't be able to make a decision whether to decode (rewrap) or not.
        MessagingService.instance().versions.set(
            HintsEndpointProvider.instance.endpointForHost(StorageService.instance.getLocalHostUUID()),
            MessagingService.current_version);

        if (!HintsService.instance.isShutDown())
        {
            HintsService.instance.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }

        isAlive.set(true);

        HintsService.instance = new HintsService(e -> isAlive.get());

        HintsService.instance.startDispatch();
    }

    protected MockMessagingSpy sendHintsAndResponses(TableMetadata ignored, int noOfHints, int noOfResponses)
    {
        return sendHintsAndResponses(noOfHints, noOfResponses);
    }

    protected MockMessagingSpy sendHintsAndResponses(int noOfHints, int noOfResponses)
    {
        // create spy for hint messages, but only create responses for noOfResponses hints
        Message<NoPayload> message = Message.internalResponse(HINT_RSP, NoPayload.noPayload);

        MockMessagingSpy spy;
        if (noOfResponses != -1)
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respondN(message, noOfResponses);
        }
        else
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respond(message);
        }

        writeHints(StorageService.instance.getLocalHostUUID(), noOfHints);
        return spy;
    }

    protected HintsStore writeAndFlushHints(TableMetadata ignored, UUID hostId, int noOfHints)
    {
        return writeAndFlushHints(hostId, noOfHints);
    }

    protected HintsStore writeAndFlushHints(UUID hostId, int noOfHints)
    {
        writeHints(hostId, noOfHints);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));

        // close the write so hints are available for dispatching
        HintsStore store = HintsService.instance.getCatalog().get(hostId);
        store.closeWriter();

        return store;
    }

    protected void writeHints(UUID hostId, int noOfHints)
    {
        // create and write noOfHints using service
        for (int i = 0; i < noOfHints; i++)
        {
            long now = System.currentTimeMillis();
            DecoratedKey dkey = dk(String.valueOf(i));
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, dkey).timestamp(now);
            builder.row("column0").add("val", "value0");
            Hint hint = Hint.create(builder.buildAsMutation(), now);
            HintsService.instance.write(hostId, hint);
        }
    }
}
