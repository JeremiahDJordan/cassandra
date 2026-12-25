/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.db.commitlog;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.security.EncryptionContextGenerator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class EncryptedCommitLogStartTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.commitlog_compression = null;
            config.transparent_data_encryption_options = EncryptionContextGenerator.createEncryptionOptions();
            return config;
        });
    }

    @Test
    public void testStartWithEncryptionAndNoCompression() throws Exception
    {
        assertEquals(DiskAccessMode.standard, DatabaseDescriptor.getCommitLogWriteDiskAccessMode());

        CommitLog.instance.start();
        try
        {
            assertTrue(CommitLog.instance.segmentManager.allocatingFrom() instanceof EncryptedSegment);
        }
        finally
        {
            CommitLog.instance.stopUnsafe(true);
        }
    }
}
