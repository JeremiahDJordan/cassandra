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

package org.apache.cassandra.distributed.test.sensors;

import com.datastax.driver.core.ExecutionInfo;
import com.datastax.driver.core.Session;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.JavaDriverUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.sensors.ActiveSensorsFactory;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

public class SensorsNativeProtocolTest extends TestBaseImpl
{
    /**
     * A response with both client warnings and sensors in its custom payload.
     */
    @Test
    public void testSensorsWithClientWarning() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SENSORS_FACTORY, ActiveSensorsFactory.class.getName())
                                                             .set(CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL, true);
             Cluster cluster = init(Cluster.build(1).withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)).start());
             com.datastax.driver.core.Cluster driver = JavaDriverUtils.create(cluster);
             Session session = driver.connect())
        {
            session.execute(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            session.execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));

            ExecutionInfo info = session.execute(withKeyspace("SELECT count(*) FROM %s.tbl")).getExecutionInfo();
            Assertions.assertThat(info.getWarnings()).contains("Aggregation query used without partition key");
            Assertions.assertThat(info.getIncomingPayload()).containsKey(withKeyspace("READ_BYTES_REQUEST.%s.tbl"));
        }
    }
}
