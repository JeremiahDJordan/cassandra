/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.hints;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.RateLimiter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The hints files of DSE 6.8 and 6.9, which a node delivers in any mode, and those a node in a DSE mode writes, which
 * DSE delivers after the node goes back to DSE.
 */
public class DseModeHintsTest extends CQLTester
{
    private static final UUID HOST_ID = UUID.randomUUID();

    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        MockMessagingService.cleanup();
    }

    @Test
    public void testHintsFileVersion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata table = currentTableMetadata();
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            File directory = new File(Files.createTempDirectory(null));
            try
            {
                List<Mutation> written = new ArrayList<>();
                HintsDescriptor descriptor = new HintsDescriptor(HOST_ID, currentTimeMillis());
                try (HintsBufferPool pool = new HintsBufferPool(256 * 1024, (buffer, p) -> {}))
                {
                    for (int k = 0; k < 10; k++)
                    {
                        Mutation mutation = new RowUpdateBuilder(table, k, k).clustering(k).add("v", "v" + k).build();
                        written.add(mutation);
                        pool.write(Collections.singleton(HOST_ID), Hint.create(mutation, currentTimeMillis()));
                    }
                    try (HintsWriter writer = HintsWriter.create(directory, descriptor);
                         HintsWriter.Session session = writer.newSession(ByteBuffer.allocate(64 * 1024)))
                    {
                        Iterator<ByteBuffer> hints = pool.currentBuffer().consumingHintsIterator(HOST_ID);
                        while (hints.hasNext())
                            session.append(hints.next());
                    }
                }
                assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_30);
                assertThat(descriptor.fileName()).isEqualTo(HOST_ID + "-" + descriptor.timestamp + "-1.hints");

                List<String> read = new ArrayList<>();
                try (HintsReader reader = HintsReader.open(descriptor.file(directory)))
                {
                    assertThat(reader.descriptor().version).isEqualTo(HintsDescriptor.VERSION_30);
                    for (HintsReader.Page page : reader)
                        page.hintsIterator().forEachRemaining(hint -> read.add(hint.mutation().toString(false)));
                }
                assertThat(read).containsExactlyElementsOf(Lists.transform(written, m -> m.toString(false)));
            }
            finally
            {
                directory.deleteRecursive();
            }
        }
    }

    @Test
    public void testDseHintsFileDelivered() throws Throwable
    {
        schemaChange("CREATE KEYSPACE clh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE clh.t (k int, c int, v text, l list<int>, PRIMARY KEY (k, c)) WITH ID = " + DseFixtures.KILLED_NODE_TABLE_ID);
        for (String release : DseFixtures.KILLED_NODE_RELEASES.keySet())
        {
            // DSE 5.1's hints files are those of Apache Cassandra 3.11
            boolean dse51 = DseFixtures.KILLED_NODE_RELEASES.get(release) == StorageCompatibilityMode.DSE_5_1;
            File directory = new File(Files.createTempDirectory(null));
            try
            {
                DseFixtures.copyKilledNodeFiles(release, "hints", directory.toPath());
                // the companions DSE writes when it closes a hints file
                String name = Iterables.getOnlyElement(Arrays.asList(directory.tryListNames()));
                String stem = name.substring(0, name.length() - ".hints".length());
                Files.write(directory.toPath().resolve(stem + ".crc32"), "0".getBytes(StandardCharsets.US_ASCII));
                if (!dse51)
                    Files.write(directory.toPath().resolve(stem + "-Statistics.hints"), new byte[8]);

                execute("TRUNCATE clh.t");
                HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
                HintsStore store = Iterables.getOnlyElement(catalog.stores().collect(Collectors.toList()));
                HintsDescriptor descriptor = store.poll();
                assertThat(descriptor.version).isEqualTo(dse51 ? HintsDescriptor.VERSION_30 : HintsDescriptor.VERSION_DSE_68);
                assertThat(descriptor.fileName()).endsWith(dse51 ? "-1.hints" : "-v1.hints");

                // to a DSE node and to a node of this release, at its version: the 13 hints of clh.t; those of clh.u,
                // unknown here, are skipped
                for (int version : new int[]{ MessagingService.VERSION_3014, MessagingService.current_version })
                {
                    MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));
                    try (HintsDispatcher dispatcher = HintsDispatcher.create(descriptor.file(directory), RateLimiter.create(1_000_000_000),
                                                                             FBUtilities.getBroadcastAddressAndPort(), store.hostId,
                                                                             version, () -> false))
                    {
                        assertThat(dispatcher.dispatch()).isTrue();
                    }
                    List<Mutation> sent = new ArrayList<>();
                    for (Message<?> message : spy.captureMessageOut(spy.messagesIntercepted()).get(10, TimeUnit.SECONDS))
                    {
                        DataOutputBuffer out = new DataOutputBuffer();
                        HintMessage.serializer.serialize((HintMessage) message.payload, out, version);
                        Mutation mutation = HintMessage.serializer.deserialize(new DataInputBuffer(out.toByteArray()), version).hint().mutation();
                        if (mutation.getKeyspaceName().equals("clh"))
                            sent.add(mutation);
                    }
                    MockMessagingService.cleanup();
                    assertThat(sent).hasSize(13);
                    sent.forEach(Mutation::apply);
                }

                store.delete(descriptor);
                assertThat(directory.tryListNames()).isEmpty();
            }
            finally
            {
                directory.deleteRecursive();
            }

            assertRows(execute("SELECT k, c, v, l FROM clh.t"),
                       row(5, 1, "v5", list(5, 5)),
                       row(5, 2, "w5", null),
                       row(1, 1, "v1", list(1, 1)),
                       row(1, 2, "w1", null),
                       row(2, 2, "w2", null),
                       row(4, 1, "ttl", list(4, 4)),
                       row(4, 2, "w4", null));
        }
    }
}
