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

package org.apache.cassandra.streaming.async;

import java.net.UnknownHostException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionInitiator.SslFallbackConnectionType;
import org.apache.cassandra.net.OutboundConnectionSettings;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class NettyStreamingConnectionFactoryTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testNoPlainTextFallbackInDseMode() throws UnknownHostException
    {
        OutboundConnectionSettings settings = new OutboundConnectionSettings(InetAddressAndPort.getByName("127.0.0.2"))
                                              .withEncryption(new ServerEncryptionOptions().withInternodeEncryption(InternodeEncryption.dc)
                                                                                           .withOptional(true));
        assertThat(NettyStreamingConnectionFactory.sslFallbacks(settings)).containsExactly(SslFallbackConnectionType.values());

        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_5_1 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
                assertThat(NettyStreamingConnectionFactory.sslFallbacks(settings)).containsExactly(SslFallbackConnectionType.SERVER_CONFIG);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }
}
