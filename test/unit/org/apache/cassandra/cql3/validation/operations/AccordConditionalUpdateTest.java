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
 * Conditional updates of tables with {@code transactional_mode = 'full'}, which Accord executes.
 */
public class AccordConditionalUpdateTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testConditionsOnStaticAndRegularColumn()
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
        exec("INSERT INTO %s (k, c, s, v) VALUES (1, 1, 10, 0)");

        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 10 AND v = 99"), row(false, 0, 10));
        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 99 AND v = 0"), row(false, 0, 10));
        assertRowsNet(exec("SELECT v FROM %s WHERE k = 1"), row(0));

        assertRowsNet(exec("UPDATE %s SET v = 1 WHERE k = 1 AND c = 1 IF s = 10 AND v = 0"), row(true));
        assertRowsNet(exec("SELECT v FROM %s WHERE k = 1"), row(1));
    }

    private ResultSet exec(String query)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        statement.setSerialConsistencyLevel(ConsistencyLevel.SERIAL);
        return sessionNet().execute(statement);
    }
}
