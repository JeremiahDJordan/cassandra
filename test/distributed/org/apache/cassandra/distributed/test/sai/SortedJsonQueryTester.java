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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import com.google.common.collect.AbstractIterator;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.impl.RowUtil;
import org.apache.cassandra.index.json.InternalSearch;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tables with a JSON index and writes to single nodes, so that each replica has a known state.
 */
public abstract class SortedJsonQueryTester extends JsonIndexTestBase
{
    static final String BY_PRICE = "{\"sort\": {\"price\": 1}}";
    static final int[] PAGE_SIZES = { 1, 2, 3, 7, 100 };
    static final int[] ALL = { 1, 2, 3 };

    private static int tables;

    String table;

    protected String indexClass()
    {
        return ScanningJsonIndex.class.getName();
    }

    static Cluster start(int nodes) throws IOException
    {
        return start(nodes, 1);
    }

    static Cluster start(int nodes, int tokens) throws IOException
    {
        return Cluster.build(nodes)
                      .withTokenCount(tokens)
                      .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                  .set("dynamic_snitch", false)
                                                  // the rows of a page share 1/8 of it
                                                  .set("internode_max_message_size", "512KiB")
                                                  .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE)
                                                  .set("hinted_handoff_enabled", false))
                      .start();
    }

    void createTable(Cluster cluster, String readRepair)
    {
        createTable(cluster, readRepair, "{}");
    }

    void createTable(Cluster cluster, String readRepair, String indexOptions)
    {
        createTable(cluster, readRepair, indexOptions, indexClass());
    }

    void createTable(Cluster cluster, String readRepair, String indexOptions, String indexClass)
    {
        String name = "t" + tables++;
        table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + ' ' + JsonTableModel.COLUMNS + " WITH read_repair = '" + readRepair + '\'');
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (doc) USING '" + indexClass +
                             "' WITH OPTIONS = " + indexOptions);
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
    }

    /**
     * The vectors are directions, so the nearest ones are those with the smallest angle to the query.
     */
    void createVectorTable(Cluster cluster, String name)
    {
        createVectorTable(cluster, name, 2, "cosine");
    }

    void createVectorTable(Cluster cluster, String name, int dimension, String similarity)
    {
        table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (id text PRIMARY KEY, doc text, note text, embedding vector<float, " + dimension + ">) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (doc) USING '" + JsonIndex.class.getName() + '\'');
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_vectors ON " + table + " (embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': '" + similarity + "'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_vectors");
    }

    static String vector(double degrees)
    {
        return "[" + Math.cos(Math.toRadians(degrees)) + ", " + Math.sin(Math.toRadians(degrees)) + ']';
    }

    void execute(Cluster cluster, int[] nodes, String statement)
    {
        for (int node : nodes)
            cluster.get(node).executeInternal(String.format(statement, table));
    }

    void insert(Cluster cluster, int[] nodes, String id, int price, long timestamp)
    {
        execute(cluster, nodes, "INSERT INTO %s (id, doc) VALUES ('" + id + "', '{\"price\": " + price + "}') USING TIMESTAMP " + timestamp);
    }

    static int[] nodes(int... nodes)
    {
        return nodes;
    }

    String query(String expression)
    {
        return "SELECT id, doc, note FROM " + table + " WHERE expr(" + table.substring(KEYSPACE.length() + 1) + "_idx, '" + expression + "')";
    }

    List<String> ids(Cluster cluster, int coordinator, ConsistencyLevel consistency, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        cluster.get(coordinator).coordinator().executeWithPaging(query(BY_PRICE), consistency, pageSize)
               .forEachRemaining(row -> ids.add((String) row[0]));
        return ids;
    }

    /**
     * Executes one page on the given coordinator and returns the first column as strings and the next paging state.
     *
     * @param state from the page before, {@code null} for the first one
     */
    static Object[] page(Cluster cluster, int coordinator, String cql, ConsistencyLevel consistency, int pageSize, byte[] state)
    {
        return cluster.get(coordinator).callOnInstance(() -> {
            ClientState client = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
            QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency.name()), Collections.emptyList(), false, PageSize.inRows(pageSize),
                                                       state == null ? null : PagingState.deserialize(ByteBuffer.wrap(state), ProtocolVersion.CURRENT),
                                                       org.apache.cassandra.db.ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
            ResultMessage.Rows rows = (ResultMessage.Rows) QueryProcessor.getStatement(cql, client).execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
            List<String> found = new ArrayList<>();
            for (List<ByteBuffer> row : rows.result.rows)
                found.add(rows.result.metadata.names.get(0).type.getString(row.get(0)));
            PagingState next = rows.result.metadata.getPagingState();
            return new Object[]{ found, next == null ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT)) };
        });
    }

    /**
     * Executes one page returning {@code id, doc, note} rows and the next paging state.
     */
    static Object[] pageRows(Cluster cluster, int coordinator, String cql, ConsistencyLevel consistency, int pageSize, byte[] state)
    {
        Object[] raw = searchPage(cluster.get(coordinator), cql, consistency, pageSize, state);
        List<Row> rows = new ArrayList<>();
        for (Object[] values : (Object[][]) raw[0])
            rows.add(new Row((String) values[0], (String) values[1], (String) values[2]));
        return new Object[]{ rows, raw[1] };
    }

    static Iterator<Object[]> searchRows(IInvokableInstance node, String cql, ConsistencyLevel consistency, int pageSize)
    {
        return new AbstractIterator<>()
        {
            private Object[][] rows;
            private int row;
            private byte[] state;

            protected Object[] computeNext()
            {
                while (rows == null || row == rows.length)
                {
                    if (rows != null && state == null)
                        return endOfData();
                    Object[] page = searchPage(node, cql, consistency, pageSize, state);
                    rows = (Object[][]) page[0];
                    state = (byte[]) page[1];
                    row = 0;
                }
                return rows[row++];
            }
        };
    }

    static Object[][] searchRows(IInvokableInstance node, String cql, ConsistencyLevel consistency)
    {
        return (Object[][]) searchPage(node, cql, consistency, Integer.MAX_VALUE, null)[0];
    }

    static Object[] searchPage(IInvokableInstance node, String cql, ConsistencyLevel consistency, int pageSize, byte[] state)
    {
        return node.callOnInstance(() -> {
            ClientState client = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
            QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency.name()), Collections.emptyList(), false,
                                                       pageSize == Integer.MAX_VALUE ? PageSize.NONE : PageSize.inRows(pageSize),
                                                       state == null ? null : PagingState.deserialize(ByteBuffer.wrap(state), ProtocolVersion.CURRENT),
                                                       org.apache.cassandra.db.ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
            ResultMessage.Rows rows = (ResultMessage.Rows) InternalSearch.prepare(cql, client).execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
            PagingState next = rows.result.metadata.getPagingState();
            return new Object[]{ RowUtil.toObjects(rows), next == null ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT)) };
        });
    }
}
