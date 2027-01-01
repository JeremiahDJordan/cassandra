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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.function.IntSupplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.common.collect.AbstractIterator;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/** The queries of the models have one search in the top-level conjunction. */
public interface InternalSearch
{
    Pattern SEARCH = Pattern.compile(" (WHERE|AND) expr\\((\\w+), (?:'((?:[^']|'')*+)'|\\?)\\)( AND)?");

    String formatQuery(String query);

    static SelectStatement prepare(String query, ClientState client, String... values)
    {
        Matcher search = SEARCH.matcher(query);
        if (!search.find() || values.length != (search.group(3) == null ? 1 : 0))
            throw new AssertionError(query);
        String index = search.group(2);
        String expression = values.length == 1 ? values[0] : search.group(3).replace("''", "'");
        String statement = search.replaceFirst(search.group(4) == null ? "" : " $1");
        SelectStatement.RawStatement raw = (SelectStatement.RawStatement) QueryProcessor.parseStatement(statement);
        return raw.withSearch(index, ByteBufferUtil.bytes(expression)).prepare(client, UnaryOperator.identity());
    }

    default ReadCommand searchCommand(String query)
    {
        SelectStatement select = prepare(formatQuery(query), ClientState.forInternalCalls());
        return (ReadCommand) select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
    }

    default ResultSet searchPage(String query, PageSize pageSize, byte[] state, String... values)
    {
        JsonCQLTester.startNetwork();
        QueryState client = QueryState.forInternalCalls();
        SelectStatement select = prepare(formatQuery(query), client.getClientState(), values);
        PagingState paging = state == null ? null : PagingState.deserialize(ByteBuffer.wrap(state), ProtocolVersion.CURRENT);
        QueryOptions options = QueryOptions.create(ConsistencyLevel.ONE, List.of(), false, pageSize, paging, ConsistencyLevel.SERIAL, ProtocolVersion.CURRENT, null);
        CoordinatorWarnings.init();
        try
        {
            ResultSet result = ((ResultMessage.Rows) QueryProcessor.instance.process(select, client, options, Dispatcher.RequestTime.forImmediateExecution())).result;
            CoordinatorWarnings.done();
            return result;
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
    }

    default UntypedResultSet executeLocalSearch(String query, String... values)
    {
        return executeLocalSearch(QueryState.forInternalCalls(), query, values);
    }

    /**
     * @param state with the time of the search
     */
    default UntypedResultSet executeLocalSearch(QueryState state, String query, String... values)
    {
        SelectStatement select = prepare(formatQuery(query), state.getClientState(), values);
        return UntypedResultSet.create(select.executeLocally(state, QueryOptions.DEFAULT).result);
    }

    default UntypedResultSet executeSearch(String query, String... values)
    {
        return UntypedResultSet.create(searchPage(query, PageSize.NONE, null, values));
    }

    default Iterable<UntypedResultSet.Row> searchRows(String query, int pageSize, String... values)
    {
        return searchRows(query, () -> pageSize, values);
    }

    default Iterable<UntypedResultSet.Row> searchRows(String query, IntSupplier pageSize, String... values)
    {
        return () -> new AbstractIterator<>()
        {
            private Iterator<UntypedResultSet.Row> rows = Collections.emptyIterator();
            private PagingState next;
            private boolean first = true;

            protected UntypedResultSet.Row computeNext()
            {
                while (!rows.hasNext())
                {
                    if (!first && next == null)
                        return endOfData();
                    byte[] state = first ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT));
                    ResultSet page = searchPage(query, PageSize.inRows(pageSize.getAsInt()), state, values);
                    rows = UntypedResultSet.create(page).iterator();
                    next = page.metadata.getPagingState();
                    first = false;
                }
                return rows.next();
            }
        };
    }
}
