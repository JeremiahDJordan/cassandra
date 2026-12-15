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

package org.apache.cassandra.config;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.service.StorageService;

import static org.junit.Assert.assertEquals;

public class NativeTransportMaxMessageSizeTest
{
    @BeforeClass
    public static void setupClass()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.native_transport_max_message_size = new DataStorageSpec.LongBytesBound("2000B");
        config.native_transport_max_request_data_in_flight = new DataStorageSpec.LongBytesBound("4000B");
        config.native_transport_max_request_data_in_flight_per_ip = new DataStorageSpec.LongBytesBound("4000B");
        DatabaseDescriptor.daemonInitialization(() -> config);
    }

    @Test
    public void testConfiguredMaxMessageSizeFollowsInFlightLimits()
    {
        assertEquals(2000, DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes());

        StorageService.instance.setNativeTransportMaxConcurrentRequestsInBytes(1000);
        assertEquals(1000, DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes());

        StorageService.instance.setNativeTransportMaxConcurrentRequestsInBytesPerIp(500);
        assertEquals(500, DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes());

        StorageService.instance.setNativeTransportMaxConcurrentRequestsInBytesPerIp(4000);
        assertEquals(1000, DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes());

        StorageService.instance.setNativeTransportMaxConcurrentRequestsInBytes(4000);
        assertEquals(2000, DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes());
    }
}
