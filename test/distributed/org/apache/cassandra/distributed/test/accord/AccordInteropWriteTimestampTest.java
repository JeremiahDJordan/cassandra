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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.service.accord.AccordService;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Transactions whose reads Cassandra executes itself, and that write other keys than they read
 */
public class AccordInteropWriteTimestampTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordInteropWriteTimestampTest.class);

    @BeforeClass
    public static void setupClass() throws IOException
    {
        setupCluster(builder -> builder, 3);
        SHARED_CLUSTER.schemaChange("CREATE KEYSPACE rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @Override
    protected Logger logger()
    {
        return logger;
    }

    /**
     * Nodes 2 and 3 write the same key at the same microsecond
     */
    @Test
    public void testWritesWithSameHlc()
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE rf1.tbl_read (k int PRIMARY KEY, v int) WITH transactional_mode='test_interop_read'");
        SHARED_CLUSTER.schemaChange("CREATE TABLE rf1.tbl_written (k int PRIMARY KEY, v int) WITH transactional_mode='full'");
        for (int k = 0; k < 20; k++)
            SHARED_CLUSTER.coordinator(1).execute("INSERT INTO rf1.tbl_read (k, v) VALUES (?, 1)", ConsistencyLevel.ALL, k);
        int read = keyOfNode(2);
        int written = keyOfNode(1);

        long start = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis() + 60_000);
        for (int i = 0; i < 20; i++)
        {
            long hlc = start + TimeUnit.SECONDS.toMicros(i);
            for (int node = 2; node <= 3; node++)
                SHARED_CLUSTER.get(node).runOnInstance(() -> AccordService.unsafeInstance().node().uniqueNow(hlc));

            // the higher value wins if the timestamps are the same
            SHARED_CLUSTER.coordinator(2).execute("BEGIN TRANSACTION\n" +
                                                  "  UPDATE rf1.tbl_written SET v = 2 WHERE k = " + written + ";\n" +
                                                  "  UPDATE rf1.tbl_written SET v = 2 WHERE k = " + read + ";\n" +
                                                  "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            SHARED_CLUSTER.coordinator(3).execute("BEGIN TRANSACTION\n" +
                                                  "  LET r = (SELECT v FROM rf1.tbl_read WHERE k = " + read + ");\n" +
                                                  "  IF r.v = 1 THEN\n" +
                                                  "    UPDATE rf1.tbl_written SET v = 1 WHERE k = " + written + ";\n" +
                                                  "  END IF\n" +
                                                  "COMMIT TRANSACTION", ConsistencyLevel.QUORUM);
            assertRows(SHARED_CLUSTER.coordinator(1).execute("SELECT v FROM rf1.tbl_written WHERE k = ?", ConsistencyLevel.SERIAL, written), row(1));
        }
    }

    private static int keyOfNode(int node)
    {
        Object[][] rows = SHARED_CLUSTER.get(node).executeInternal("SELECT k FROM rf1.tbl_read LIMIT 1");
        return (int) rows[0][0];
    }
}
