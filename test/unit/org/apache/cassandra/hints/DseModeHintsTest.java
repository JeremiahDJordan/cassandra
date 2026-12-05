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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.RateLimiter;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The hints files of DSE 6.8 and 6.9, which a node delivers in any mode.
 */
public class DseModeHintsTest extends CQLTester
{
    @After
    public void cleanupMessaging()
    {
        MockMessagingService.cleanup();
    }

    @Test
    public void testDseHintsFileDelivered() throws Throwable
    {
        schemaChange("CREATE KEYSPACE clh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE clh.t (k int, c int, v text, l list<int>, PRIMARY KEY (k, c)) WITH ID = " + DseFixtures.KILLED_NODE_TABLE_ID);
        for (String release : DseFixtures.KILLED_NODE_RELEASES.keySet())
        {
            File directory = new File(Files.createTempDirectory(null));
            try
            {
                DseFixtures.copyKilledNodeFiles(release, "hints", directory.toPath());
                // the companions DSE writes when it closes a hints file
                String name = Iterables.getOnlyElement(Arrays.asList(directory.tryListNames()));
                String stem = name.substring(0, name.length() - ".hints".length());
                Files.write(directory.toPath().resolve(stem + ".crc32"), "0".getBytes(StandardCharsets.US_ASCII));
                Files.write(directory.toPath().resolve(stem + "-Statistics.hints"), new byte[8]);

                execute("TRUNCATE clh.t");
                HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
                HintsStore store = Iterables.getOnlyElement(catalog.stores().collect(Collectors.toList()));
                HintsDescriptor descriptor = store.poll();
                assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_DSE_68);
                assertThat(descriptor.fileName()).endsWith("-v1.hints");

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
