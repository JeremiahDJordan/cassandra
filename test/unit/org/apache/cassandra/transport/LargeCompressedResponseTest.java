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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class LargeCompressedResponseTest extends CQLTester
{
    private static final String ON_REQUEST_THREAD = "Thread.currentThread().getName().startsWith(\"Native-Transport-Requests\")";

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        CQLTester.requireNetwork();
    }

    @Test
    public void testErrorWhileCompressing() throws Throwable
    {
        testErrorWhileCompressing(null, "TRUE", true);
        testErrorWhileCompressing(new DataStorageSpec.IntBytesBound(4096), "TRUE", true);
    }

    @Test
    public void testCompressionThread() throws Throwable
    {
        testErrorWhileCompressing(null, "!" + ON_REQUEST_THREAD, true);
        testErrorWhileCompressing(new DataStorageSpec.IntBytesBound(4096), "!" + ON_REQUEST_THREAD, false);

        // the event loop compresses a response that can't be compressed on the request thread
        testErrorWhileCompressing(new DataStorageSpec.IntBytesBound(4096), ON_REQUEST_THREAD, false);
    }

    private void testErrorWhileCompressing(DataStorageSpec.IntBytesBound threshold, String condition, boolean expectError) throws Throwable
    {
        DatabaseDescriptor.setNativeTransportLargeResponseThreshold(threshold);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v blob)");
        execute("INSERT INTO %s (k, v) VALUES (1, ?)", ByteBuffer.allocate(100_000));

        // the client compresses its requests with the same class
        Injection failure = Injections.newCustom("fail_compression")
                                      .add(InvokePointBuilder.newInvokePoint()
                                                             .onClass("org.apache.cassandra.transport.Compressor$LZ4Compressor")
                                                             .onMethod("compress"))
                                      .add(ActionBuilder.newActionBuilder()
                                                        .conditions()
                                                        .when("$1.body.readableBytes() >= 100000").and().when(condition)
                                                        .actions()
                                                        .doThrow(InternalError.class, Expression.quote("injected")))
                                      .build();
        QueryMessage query = new QueryMessage(formatQuery("SELECT v FROM %s"), QueryOptions.DEFAULT);
        query.setStreamId(7);
        try (SimpleClient client = new SimpleClient(nativeAddr.getHostAddress(), nativePort, ProtocolVersion.V4, new EncryptionOptions()))
        {
            client.connect(true);
            assertTrue(client.execute(query) instanceof ResultMessage.Rows);

            Injections.inject(failure);
            Message.Response response = client.execute(query, false);
            if (!expectError)
            {
                assertTrue(response instanceof ResultMessage.Rows);
                return;
            }
            assertEquals(ExceptionCode.SERVER_ERROR, ((ErrorMessage) response).error.code());
            assertEquals(7, response.getStreamId());
        }
        finally
        {
            Injections.deleteAll();
        }
    }
}
