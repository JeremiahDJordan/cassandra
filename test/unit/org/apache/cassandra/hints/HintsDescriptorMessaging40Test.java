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

import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.net.MessagingService;

import static junit.framework.Assert.assertEquals;

public class HintsDescriptorMessaging40Test
{
    @BeforeClass
    public static void setUpClass()
    {
        // the node runs at the Apache Cassandra 4.0 messaging version
        CassandraRelevantProperties.DS_CURRENT_MESSAGING_VERSION.setInt(MessagingService.VERSION_40);
    }

    @Test
    public void testMessagingVersion40()
    {
        assertEquals(MessagingService.VERSION_40, MessagingService.current_version);
        assertEquals(HintsDescriptor.VERSION_40, new HintsDescriptor(UUID.randomUUID(), System.currentTimeMillis()).version);

        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_12 })
            assertEquals(version, HintsDescriptor.messagingVersion(HintsDescriptor.hintsVersionFromMessagingVersion(version)));

        // a hints file that has the messaging version 12 as its version
        assertEquals(MessagingService.VERSION_40, HintsDescriptor.messagingVersion(MessagingService.VERSION_40));
    }
}
