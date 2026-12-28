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

package org.apache.cassandra.index.sai.cql;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the top-K SAI queries whose row filter can't be strictly applied on replicas at the requested consistency
 * level, because they need reconciliation and intersect several mutable columns (CASSANDRA-19018), with non-strict
 * replica filtering enabled and disabled.
 */
@RunWith(Parameterized.class)
public class NonStrictFilteringQueryTest extends SAITester
{
    @Parameterized.Parameter
    public boolean nonStrict;

    @Parameterized.Parameters(name = "nonStrict={0}")
    public static Collection<Object[]> parameters()
    {
        return Arrays.asList(new Object[]{ false }, new Object[]{ true });
    }

    private String keyspace;
    private boolean previousNonStrict;

    @Before
    public void setup()
    {
        previousNonStrict = DatabaseDescriptor.getSAINonStrictReplicaFilteringEnabled();
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(nonStrict);

        // With more than one replica, reads at QUORUM need reconciliation at the coordinator
        keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}");
        createTable(keyspace, "CREATE TABLE %s (k int, c int, a int, b int, v int, PRIMARY KEY (k, c))");
        createIndex(keyspace, "CREATE INDEX ON %s(a) USING 'sai'");
        createIndex(keyspace, "CREATE INDEX ON %s(b) USING 'sai'");
        createIndex(keyspace, "CREATE INDEX ON %s(v) USING 'sai'");
    }

    @After
    public void restoreNonStrictFiltering()
    {
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(previousNonStrict);
    }

    /**
     * Downgrading the consistency level of top-K queries doesn't build their row filter twice, which would repeat its
     * validations and guardrail warnings.
     */
    @Test
    public void testTopKQueriesBuildTheirRowFilterOnce()
    {
        int warnThreshold = Guardrails.instance.getQueryFiltersWarnThreshold();
        int failThreshold = Guardrails.instance.getQueryFiltersFailThreshold();
        Guardrails.instance.setQueryFiltersThreshold(1, -1);
        try
        {
            for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
            {
                ClientWarn.instance.captureWarnings();
                try
                {
                    String table = keyspace + '.' + currentTable();
                    SelectStatement select = (SelectStatement) parseStatement("SELECT * FROM " + table + " WHERE a = 1 AND b = 2 ORDER BY v LIMIT 10");
                    QueryOptions options = options(consistency);
                    ReadQuery query = externalQuery(select, options);
                    assertThat(query.isTopK()).isTrue();
                    assertThat(query.rowFilter().needsReconciliation()).isFalse();

                    List<String> warnings = ClientWarn.instance.getWarnings();
                    assertThat(warnings).isNotNull();
                    assertThat(warnings.stream().filter(w -> w.contains("column value filters"))).hasSize(1);
                }
                finally
                {
                    ClientWarn.instance.resetWarnings();
                }
            }
        }
        finally
        {
            Guardrails.instance.setQueryFiltersThreshold(warnThreshold, failThreshold);
        }
    }

    /**
     * A read whose partition key IN selects a single partition, by its values or with a token restriction, reads that
     * partition.
     */
    @Test
    public void testPartitionKeyINOfSinglePartition()
    {
        String table = keyspace + '.' + currentTable();
        for (int k = 1; k <= 2; k++)
            execute("INSERT INTO " + table + " (k, c, a, b) VALUES (?, 0, 1, 2)", k);
        String filter = " AND a = 1 AND b = 2";
        assertRows(executeAtQuorum("SELECT k FROM " + table + " WHERE k IN (1, 2) AND token(k) = token(2)" + filter), row(2));
        assertRows(executeAtQuorum("SELECT k FROM " + table + " WHERE k IN ?" + filter,
                                   ListType.getInstance(Int32Type.instance, false).decompose(Collections.singletonList(2))), row(2));

        createTable(keyspace, "CREATE TABLE %s (k1 int, k2 int, a int, b int, PRIMARY KEY ((k1, k2)))");
        createIndex(keyspace, "CREATE INDEX ON %s(a) USING 'sai'");
        createIndex(keyspace, "CREATE INDEX ON %s(b) USING 'sai'");
        table = keyspace + '.' + currentTable();
        for (int k = 1; k <= 2; k++)
            execute("INSERT INTO " + table + " (k1, k2, a, b) VALUES (?, 3, 1, 2)", k);
        assertRows(executeAtQuorum("SELECT k1, k2 FROM " + table + " WHERE (k1, k2) IN ((1, 3), (2, 3)) AND token(k1, k2) = token(2, 3)" + filter),
                   row(2, 3));
        assertRows(executeAtQuorum("SELECT k1, k2 FROM " + table + " WHERE k1 IN (1, 2) AND k2 = 3 AND token(k1, k2) = token(2, 3)" + filter),
                   row(2, 3));
    }

    /** Executes the query on this node, with the read that a coordinator does at QUORUM. */
    private UntypedResultSet executeAtQuorum(String query, ByteBuffer... values)
    {
        SelectStatement select = (SelectStatement) parseStatement(query);
        QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, Arrays.asList(values));
        return UntypedResultSet.create(select.executeLocally(QueryState.forInternalCalls(), options).result);
    }

    private static QueryOptions options(ConsistencyLevel consistency)
    {
        return QueryOptions.forInternalCalls(consistency, Collections.emptyList());
    }

    private static ReadQuery externalQuery(SelectStatement select, QueryOptions options)
    {
        ClientState state = ClientState.forExternalCalls(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9042));
        return select.getQuery(options,
                               state,
                               select.getSelection().newSelectors(options).getColumnFilter(),
                               FBUtilities.nowInSeconds(),
                               select.getLimit(options),
                               select.getPerPartitionLimit(options),
                               select.getOffset(options),
                               select.getAggregationSpec(options));
    }
}
