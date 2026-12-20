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
package org.apache.cassandra.transport;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.BatchQueryOptions;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.MD5Digest;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_QUERY_HANDLER_CLASS;
import static org.assertj.core.api.Assertions.assertThat;

public class QueryHandlerEvictPreparedTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        CUSTOM_QUERY_HANDLER_CLASS.setString("org.apache.cassandra.transport.QueryHandlerEvictPreparedTest$CachingQueryHandler");
        CQLTester.setUpClass();
        requireNetwork();
    }

    @Test
    public void testExecuteStaleStatementKeptByHandler() throws Throwable
    {
        assertThat(ClientState.getCQLQueryHandler()).isInstanceOf(CachingQueryHandler.class);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");

        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            ResultMessage.Prepared select = client.prepare(formatQuery("SELECT v FROM %s WHERE pk = 1"));
            execute("DROP TABLE %s");

            // the handler still serves the statement, so asking the client to prepare it again would not help
            Message.Response response = client.execute(new ExecuteMessage(select.statementId, select.resultMetadataId, QueryOptions.DEFAULT), false);
            assertThat(response).isInstanceOf(ErrorMessage.class);
            assertThat(((ErrorMessage) response).error.code()).isEqualTo(ExceptionCode.INVALID);
        }
    }

    /**
     * A query handler with its own prepared statements cache, which schema changes don't invalidate.
     */
    public static class CachingQueryHandler implements QueryHandler
    {
        private final Map<MD5Digest, QueryHandler.Prepared> preparedStatements = new ConcurrentHashMap<>();

        @Override
        public CQLStatement parse(String query, QueryState state, QueryOptions options)
        {
            return QueryProcessor.instance.parse(query, state, options);
        }

        @Override
        public ResultMessage process(CQLStatement statement,
                                     QueryState state,
                                     QueryOptions options,
                                     Map<String, ByteBuffer> customPayload,
                                     Dispatcher.RequestTime requestTime)
        {
            return QueryProcessor.instance.process(statement, state, options, customPayload, requestTime);
        }

        @Override
        public ResultMessage.Prepared prepare(String query, ClientState clientState, Map<String, ByteBuffer> customPayload)
        {
            ResultMessage.Prepared result = QueryProcessor.instance.prepare(query, clientState, customPayload);
            preparedStatements.put(result.statementId, QueryProcessor.instance.getPrepared(result.statementId));
            return result;
        }

        @Override
        public QueryHandler.Prepared getPrepared(MD5Digest id)
        {
            return preparedStatements.get(id);
        }

        @Override
        public ResultMessage processPrepared(CQLStatement statement,
                                             QueryState state,
                                             QueryOptions options,
                                             Map<String, ByteBuffer> customPayload,
                                             Dispatcher.RequestTime requestTime)
        {
            return QueryProcessor.instance.processPrepared(statement, state, options, customPayload, requestTime);
        }

        @Override
        public ResultMessage processBatch(BatchStatement statement,
                                          QueryState state,
                                          BatchQueryOptions options,
                                          Map<String, ByteBuffer> customPayload,
                                          Dispatcher.RequestTime requestTime)
        {
            return QueryProcessor.instance.processBatch(statement, state, options, customPayload, requestTime);
        }
    }
}
