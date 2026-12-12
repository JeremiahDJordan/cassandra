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

import java.util.ArrayList;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.transport.messages.ResultMessage;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;

import static org.junit.Assert.assertEquals;

public class EnvelopeTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testEncodePreV5Response()
    {
        for (ProtocolVersion version : ProtocolVersion.SUPPORTED)
        {
            if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
                continue;

            Message.Response response = new ResultMessage.Void();
            if (version.isGreaterOrEqualTo(ProtocolVersion.V4))
                response.setWarnings(List.of("a warning"));
            Envelope envelope = response.encode(version, 7);
            ByteBuf headerAndBody = Unpooled.wrappedBuffer(envelope.encodeHeader(), envelope.body.retainedDuplicate());
            String expected = ByteBufUtil.hexDump(headerAndBody);
            headerAndBody.release();

            List<Object> encoded = new ArrayList<>();
            Envelope.Encoder.instance.encode(null, envelope, encoded);
            assertEquals(1, encoded.size());
            ByteBuf buffer = (ByteBuf) encoded.get(0);
            assertEquals(expected, ByteBufUtil.hexDump(buffer));
            buffer.release();
        }
    }
}
