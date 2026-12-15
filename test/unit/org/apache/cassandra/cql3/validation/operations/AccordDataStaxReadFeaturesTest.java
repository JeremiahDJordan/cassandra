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
package org.apache.cassandra.cql3.validation.operations;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.SelectOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads of an Accord table, which every node reads at the messaging version of Apache Cassandra 6.0, with the DataStax
 * read features that this version doesn't carry.
 */
public class AccordDataStaxReadFeaturesTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testDataStaxOnlyReadFeatures() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        exec("INSERT INTO %s (k, c, v) VALUES (0, 0, 1)");
        assertRowsNet(exec("SELECT k FROM %s WHERE v = 1"), row(0));

        assertThatThrownBy(() -> exec("SELECT k FROM %s WHERE v = 1 WITH optimizer_options = {'use_term_statistics': 'false'}"))
        .hasMessageContaining(String.format(RowFilter.ACCORD_UNSUPPORTED_FEATURE_ERROR, SelectOptions.OPTIMIZER_OPTIONS));
        assertThatThrownBy(() -> exec("SELECT k FROM %s WHERE v = 1 OR v = 2"))
        .hasMessageContaining(String.format(RowFilter.ACCORD_UNSUPPORTED_FEATURE_ERROR, "The OR operator"));
    }

    @Test
    public void testThreeValuedNegations()
    {
        withStorageCompatibilityMode(StorageCompatibilityMode.NONE, () -> {
            createTable("CREATE TABLE %s (k int, c int, s set<int>, m map<int, int>, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'");
            exec("INSERT INTO %s (k, c, m) VALUES (0, 0, {2:2})");
            exec("INSERT INTO %s (k, c, s, m) VALUES (0, 1, {2}, {1:2})");
            exec("INSERT INTO %s (k, c, s, m) VALUES (0, 2, {1}, {1:1})");
            assertRowsNet(exec("SELECT c FROM %s WHERE k = 0 AND s NOT CONTAINS 1 ALLOW FILTERING"), row(1));
            assertRowsNet(exec("SELECT c FROM %s WHERE k = 0 AND m[1] != 1 ALLOW FILTERING"), row(1));
            return null;
        });
    }

    private ResultSet exec(String query)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        return sessionNet().execute(statement);
    }
}
