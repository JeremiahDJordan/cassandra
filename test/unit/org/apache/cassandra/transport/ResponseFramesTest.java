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

package org.apache.cassandra.transport;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;

/**
 * Reads responses of the sizes that are framed differently: collated into shared frames, framed on their own, and
 * split over several frames.
 */
@RunWith(Parameterized.class)
public class ResponseFramesTest extends CQLTester
{
    private static final int THRESHOLD = 4096;

    @Parameterized.Parameter(0)
    public ProtocolVersion version;

    @Parameterized.Parameter(1)
    public boolean compress;

    @Parameterized.Parameter(2)
    public DataStorageSpec.IntBytesBound threshold;

    @Parameterized.Parameters(name = "version={0}, compress={1}, threshold={2}")
    public static List<Object[]> parameters()
    {
        List<Object[]> parameters = new ArrayList<>();
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
            for (boolean compress : new boolean[]{ false, true })
                for (DataStorageSpec.IntBytesBound threshold : new DataStorageSpec.IntBytesBound[]{ null, new DataStorageSpec.IntBytesBound(THRESHOLD) })
                    parameters.add(new Object[]{ version, compress, threshold });
        return parameters;
    }

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        CQLTester.requireNetwork();
    }

    @Before
    public void setThreshold()
    {
        DatabaseDescriptor.setNativeTransportLargeResponseThreshold(threshold);
    }

    @Test
    public void testResponseSizes() throws Throwable
    {
        int[] sizes = { 1,
                        100,
                        THRESHOLD - 200,
                        THRESHOLD,
                        50_000,
                        FrameEncoder.Payload.MAX_SIZE - 200,
                        FrameEncoder.Payload.MAX_SIZE,
                        5 * FrameEncoder.Payload.MAX_SIZE };

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v blob)");
        List<ByteBuffer> values = new ArrayList<>();
        Random random = new Random(0);
        for (int size : sizes)
        {
            byte[] incompressible = new byte[size];
            random.nextBytes(incompressible);
            values.add(ByteBuffer.wrap(incompressible));
            values.add(ByteBuffer.allocate(size));
        }
        for (int k = 0; k < values.size(); k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, values.get(k));

        try (SimpleClient client = new SimpleClient(nativeAddr.getHostAddress(), nativePort, version, new EncryptionOptions()))
        {
            client.connect(compress);
            ResultMessage.Prepared prepared = client.prepare(formatQuery("SELECT v FROM %s WHERE k = ?"));

            for (int k = 0; k < values.size(); k++)
                assertValue(values.get(k), client.execute(select(prepared, k)));

            if (version.isSmallerThan(ProtocolVersion.V5))
                return;

            List<Message.Request> requests = new ArrayList<>();
            for (int i = 0; i < 10 * values.size(); i++)
                requests.add(select(prepared, i % values.size()));
            Map<Message.Request, Message.Response> responses = client.execute(requests);
            for (int i = 0; i < requests.size(); i++)
                assertValue(values.get(i % values.size()), responses.get(requests.get(i)));
        }
    }

    private static Message.Request select(ResultMessage.Prepared prepared, int k)
    {
        QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.ONE, Collections.singletonList(ByteBufferUtil.bytes(k)));
        return new ExecuteMessage(prepared.statementId, prepared.resultMetadataId, options);
    }

    private static void assertValue(ByteBuffer expected, Message.Response response)
    {
        ResultMessage.Rows rows = (ResultMessage.Rows) response;
        assertEquals(1, rows.result.size());
        assertEquals(expected, rows.result.rows.get(0).get(0));
    }
}
