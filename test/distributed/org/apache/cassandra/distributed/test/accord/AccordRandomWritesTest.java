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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;

/**
 * A statement leaves the same data on a table that uses Accord as on one that doesn't, whatever it does with several
 * collections of a row.
 */
@RequiresClusterMetadataService
public class AccordRandomWritesTest extends TestBaseImpl
{
    private static final int STATEMENTS = 400;
    private static final String[] COLUMNS = { "v", "x", "y", "m", "n", "l", "s", "sx" };

    private final Random random = new Random(1);

    @Test
    public void testWrites() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP)).start()))
        {
            for (String mode : new String[]{ "off", "full" })
                cluster.schemaChange("CREATE TABLE " + table(mode) + " (k int, c int, v int, x set<int>, y set<int>, m map<int, int>, n map<int, int>, " +
                                     "l list<int>, s int static, sx set<int> static, PRIMARY KEY (k, c)) WITH transactional_mode = '" + mode + '\'');

            List<String> statements = new ArrayList<>();
            for (int i = 0; i < STATEMENTS; i++)
            {
                int k = random.nextInt(5);
                int c = random.nextInt(2);
                boolean exists = cluster.coordinator(1).execute("SELECT c FROM " + table("off") + " WHERE k = ? AND c = ?", ConsistencyLevel.ALL, k, c).length > 0;
                int form = random.nextInt(3);
                String statement = statement(k, c, form != 2);
                String condition = "";
                if (form == 1 && statement.startsWith("INSERT"))
                    condition = exists ? "" : " IF NOT EXISTS";
                else if (form == 1 && statement.contains(" c = "))
                    condition = exists ? " IF EXISTS" : "";
                String onAccord = String.format(statement, table("full"), condition);
                if (form == 2)
                    onAccord = "BEGIN TRANSACTION " + onAccord + "; COMMIT TRANSACTION";
                statements.add(onAccord);

                cluster.coordinator(1).execute(String.format(statement, table("off"), ""), ConsistencyLevel.ALL);
                cluster.coordinator(1).execute(onAccord, ConsistencyLevel.ALL);
                if (random.nextInt(50) == 0)
                    cluster.forEach(node -> node.flush(KEYSPACE));
                assertEquals("after " + statements, rows(cluster, "off", k), rows(cluster, "full", k));
            }
        }
    }

    private static String rows(Cluster cluster, String mode, int k)
    {
        return Arrays.deepToString(cluster.coordinator(1).execute("SELECT * FROM " + table(mode) + " WHERE k = ?", ConsistencyLevel.SERIAL, k));
    }

    /**
     * A statement with the table and the condition left open
     */
    private String statement(int k, int c, boolean allowTtl)
    {
        String ttl = allowTtl && random.nextInt(4) == 0 ? " USING TTL 100000" : "";
        List<String> columns = new ArrayList<>();
        while (columns.isEmpty())
        {
            for (String column : COLUMNS)
            {
                if (random.nextInt(3) == 0)
                    columns.add(column);
            }
        }
        boolean isStatic = columns.stream().allMatch(column -> column.startsWith("s"));
        String where = " WHERE k = " + k + (isStatic ? "" : " AND c = " + c);

        switch (random.nextInt(10))
        {
            case 0:
                return "DELETE FROM %s WHERE k = " + k + (random.nextBoolean() ? " AND c = " + c : " AND c >= " + c) + "%s";
            case 1:
                return "DELETE " + String.join(", ", columns) + " FROM %s" + where + "%s";
            case 2:
            case 3:
                List<String> values = new ArrayList<>();
                for (String column : columns)
                    values.add(value(column));
                return "INSERT INTO %s (k, c, " + String.join(", ", columns) + ") VALUES (" + k + ", " + c + ", " + String.join(", ", values) + ")%s" + ttl;
            default:
                List<String> changes = new ArrayList<>();
                for (String column : columns)
                    changes.add(change(column));
                return "UPDATE %s" + ttl + " SET " + String.join(", ", changes) + where + "%s";
        }
    }

    private String change(String column)
    {
        String value = value(column);
        boolean isMap = column.equals("m") || column.equals("n");
        switch (column.equals("v") || column.equals("s") ? 0 : random.nextInt(5))
        {
            case 0:
                return column + " = " + (random.nextInt(5) == 0 ? "null" : value);
            case 1:
                return column + " = " + column + " - " + (isMap ? value("x") : value);
            case 2:
                return isMap ? column + "[" + random.nextInt(5) + "] = " + random.nextInt(5)
                             : column.equals("l") ? "l = " + value + " + l" : column + " = " + column + " + " + value;
            default:
                return column + " = " + column + " + " + value;
        }
    }

    private String value(String column)
    {
        int a = random.nextInt(5);
        int b = random.nextInt(5);
        switch (column)
        {
            case "v":
            case "s":
                return Integer.toString(a);
            case "l":
                return "[" + a + ", " + b + "]";
            case "m":
            case "n":
                return "{" + a + ": " + b + "}";
            default:
                return "{" + a + "}";
        }
    }

    private static String table(String mode)
    {
        return KEYSPACE + ".tbl_" + mode;
    }
}
