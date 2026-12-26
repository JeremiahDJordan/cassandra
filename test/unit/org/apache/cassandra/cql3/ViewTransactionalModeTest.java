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

package org.apache.cassandra.cql3;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class ViewTransactionalModeTest extends ViewAbstractTest
{
    private static final String VIEW = "CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)";

    @Test
    public void testDefaultTransactionalMode() throws Throwable
    {
        TransactionalMode mode = DatabaseDescriptor.getAccord().default_transactional_mode;
        DatabaseDescriptor.getAccord().default_transactional_mode = TransactionalMode.full;
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
            createView(VIEW);
            assertEquals(TransactionalMode.full, getCurrentColumnFamilyStore().metadata().params.transactionalMode);

            executeAtQuorum("INSERT INTO %s (k, v) VALUES (1, 2)");
            assertRowsNet(executeAtQuorum("SELECT * FROM %s WHERE k = 1"), row(1, 2));
            assertRowsNet(executeAtQuorum("SELECT * FROM " + currentView() + " WHERE v = 2"), row(2, 1));
        }
        finally
        {
            DatabaseDescriptor.getAccord().default_transactional_mode = mode;
        }
    }

    @Test
    public void testExplicitTransactionalMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = KEYSPACE + ".view_with_mode";
        String create = String.format(VIEW, view, KEYSPACE + '.' + currentTable());

        String message = "Cannot set transactional_mode or transactional_migration_from for a materialized view";
        assertThatThrownBy(() -> executeNet(create + " WITH transactional_mode = 'full'")).hasMessageContaining(message);
        assertThatThrownBy(() -> executeNet(create + " WITH transactional_migration_from = 'full'")).hasMessageContaining(message);
        executeNet(create + " WITH transactional_mode = 'off'");
        assertThatThrownBy(() -> executeNet("ALTER MATERIALIZED VIEW " + view + " WITH transactional_mode = 'full'")).hasMessageContaining(message);

        // a statement in the metadata log is still accepted, and gives the view the epoch it had with the mode
        SchemaTransformation logged = (SchemaTransformation) QueryProcessor.getStatement("ALTER MATERIALIZED VIEW " + view + " WITH transactional_mode = 'full'", ClientState.forInternalCalls());
        Epoch epoch = ClusterMetadata.current().nextEpoch();
        Schema.instance.submit(logged);
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, "view_with_mode");
        assertEquals(TransactionalMode.off, metadata.params.transactionalMode);
        assertEquals(epoch, metadata.epoch);
    }

    private ResultSet executeAtQuorum(String query)
    {
        SimpleStatement statement = new SimpleStatement(formatQuery(query));
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        return sessionNet().execute(statement);
    }
}
