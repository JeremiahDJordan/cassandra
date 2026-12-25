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

package org.apache.cassandra.cql3.validation.operations;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

/**
 * Indexes of tables with {@code transactional_mode = 'full'}.
 */
public class AccordIndexTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testBuildOfLegacyIndex()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
        for (int c = 0; c < 3; c++)
            exec("INSERT INTO %s (k, c, v) VALUES (0, " + c + ", " + c % 2 + ")");
        assertRowsNet(exec("SELECT v FROM %s WHERE k = 0"), row(0), row(1), row(0));

        createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        assertRowsNet(exec("SELECT c FROM %s WHERE v = 0"), row(0), row(2));
    }

    private ResultSet exec(String query)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        return sessionNet().execute(statement);
    }
}
