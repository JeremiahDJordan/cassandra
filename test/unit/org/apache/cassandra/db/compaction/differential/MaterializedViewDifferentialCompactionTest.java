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

package org.apache.cassandra.db.compaction.differential;



import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Differential coverage for MATERIALIZED VIEW tables. The cursor path compacts a view unless it enforces
 * strict liveness, i.e. unless its primary key has a base column that is not in the base's primary key.
 */
public class MaterializedViewDifferentialCompactionTest extends DifferentialCompactionTester
{

    @BeforeClass
    public static void startup()
    {
        requireNetwork();
    }

    @Test
    public void materializedViewTable() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT pk, ck, v1 FROM %s " +
                                 "WHERE pk IS NOT NULL AND ck IS NOT NULL " +
                                 "PRIMARY KEY (ck, pk)");
        ColumnFamilyStore viewCfs = getColumnFamilyStore(KEYSPACE, view);
        viewCfs.disableAutoCompaction();

        for (long pk = 0; pk < 6; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ck, pk * 100 + ck, "x" + ck);
        flush(KEYSPACE, view);

        // updates and base-row deletes (view row tombstones)
        for (long pk = 0; pk < 6; pk += 2)
        {
            execute("UPDATE %s SET v1 = ? WHERE pk = ? AND ck = ?", pk * 100 + 77, pk, 0L);
            execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, 1L);
        }
        flush(KEYSPACE, view);

        // a second wave over deleted rows: tombstones meeting tombstones
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s SET v1 = ? WHERE pk = ? AND ck = ?", 999L, 2L, 1L);
        flush(KEYSPACE, view);

        assertCursorMatchesIteratorAcrossGenerations(viewCfs);
    }

    /**
     * MV + TTL: the view-generated row liveness must track the base row's TTL. This interaction has
     * produced bugs (CASSANDRA-21152).
     */
    @Test
    public void materializedViewWithTTL() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT pk, ck, v1 FROM %s " +
                                 "WHERE pk IS NOT NULL AND ck IS NOT NULL " +
                                 "PRIMARY KEY (ck, pk)");
        ColumnFamilyStore viewCfs = getColumnFamilyStore(KEYSPACE, view);
        viewCfs.disableAutoCompaction();

        long writeTimeSec = FBUtilities.nowInSeconds();

        // short-TTL rows: base row AND its view row will have expired by fixedNow below
        for (long pk = 0; pk < 6; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 1", pk, ck, pk * 100 + ck, "x" + ck);
        flush(KEYSPACE, view);

        // long-TTL rows: still alive at fixedNow, exercises live-TTL view rows alongside dead ones
        for (long pk = 10; pk < 16; pk++)
            for (long ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 86400", pk, ck, pk * 100 + ck, "y" + ck);
        flush(KEYSPACE, view);

        // a long-TTL cell on a row whose own short TTL expires
        for (long pk = 0; pk < 6; pk += 2)
            execute("UPDATE %s USING TTL 86400 SET v1 = ? WHERE pk = ? AND ck = ?", pk * 100 + 77, pk, 0L);
        flush(KEYSPACE, view);

        long fixedNow = writeTimeSec + 3; // past the short TTLs' expiry; long TTLs still alive
        assertCursorMatchesIteratorAcrossGenerations(viewCfs, () -> fixedNow);
    }
}
