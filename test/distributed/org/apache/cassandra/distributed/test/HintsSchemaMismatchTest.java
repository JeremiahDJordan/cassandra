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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_RSP;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

public class HintsSchemaMismatchTest extends TestBaseImpl
{
    @Test
    public void testHintsWaitForSchemaAgreement() throws IOException, TimeoutException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("write_request_timeout", "1000ms"))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            IMessageFilters.Filter noSchema = cluster.filters()
                                                     .verbs(SCHEMA_PUSH_REQ.id, SCHEMA_PULL_REQ.id, SCHEMA_PULL_RSP.id)
                                                     .drop();
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.other (pk int PRIMARY KEY)"), ConsistencyLevel.ONE);
            IMessageFilters.Filter noWrites = cluster.filters().outbound().verbs(MUTATION_REQ.id).from(1).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ConsistencyLevel.ONE);
            noWrites.off();

            cluster.get(1).logs().watchFor(Duration.ofMinutes(1), "Not delivering hints to endpoint");
            assertEquals(0, cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length);

            noSchema.off();
            cluster.get(2).nodetoolResult("resetlocalschema").asserts().success();
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }
}
