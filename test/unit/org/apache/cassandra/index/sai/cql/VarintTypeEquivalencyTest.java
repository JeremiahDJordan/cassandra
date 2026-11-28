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
package org.apache.cassandra.index.sai.cql;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

/**
 * Tests that varints written with redundant sign bytes ({@code 0x0003} for 3, {@code 0xff80} for -128) are found by
 * queries on their value, whatever the bytes of the query value.
 */
public class VarintTypeEquivalencyTest extends SAITester
{
    @Test
    public void testRedundantSignBytes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v varint, l list<varint>, fl frozen<list<varint>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(fl)) USING 'StorageAttachedIndex'");
        disableCompaction();

        execute("INSERT INTO %s (pk, v, l, fl) VALUES (1, 3, [3], [3])");
        execute("INSERT INTO %s (pk, v, l, fl) VALUES (2, blobAsVarint(0x0003), [blobAsVarint(0x0003)], [blobAsVarint(0x0003)])");
        execute("INSERT INTO %s (pk, v, l, fl) VALUES (3, -128, [-128], [-128])");
        execute("INSERT INTO %s (pk, v, l, fl) VALUES (4, blobAsVarint(0xffff80), [blobAsVarint(0xffff80)], [blobAsVarint(0xffff80)])");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v = 3"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v = blobAsVarint(0x0003)"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v = -128"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v = blobAsVarint(0xff80)"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= 2 AND v <= 4"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v > -129 AND v < 3"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE l CONTAINS 3"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE l CONTAINS blobAsVarint(0xff80)"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE fl CONTAINS 3"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE fl CONTAINS blobAsVarint(0xff80)"), row(3), row(4));
        });
    }
}
