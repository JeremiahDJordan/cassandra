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

package org.apache.cassandra.transport.messages;

import java.util.function.Function;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.service.AsyncRequest;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * The statements of QUERY, EXECUTE and BATCH messages that may complete without a thread that waits for the replicas
 * (see {@link AsyncRequest}).
 */
final class AsyncStatements
{
    private AsyncStatements() {}

    /**
     * Whether to execute the given statement asynchronously. Query listeners (the audit and full query logs) and
     * the end of a tracing session may block, so they keep the statement on the request thread.
     */
    static boolean executesAsync(QueryHandler handler, CQLStatement statement, boolean traceRequest)
    {
        if (traceRequest || handler.getClass() != QueryProcessor.class || QueryEvents.instance.hasListeners())
            return false;
        if (statement instanceof SelectStatement)
            return DatabaseDescriptor.getNativeTransportAsyncReadCompletionEnabled();
        return (statement instanceof ModificationStatement || statement instanceof BatchStatement)
               && DatabaseDescriptor.getNativeTransportAsyncWriteCompletionEnabled();
    }

    /**
     * Returns the response that {@code afterProcess} makes of the processed result, or that {@code handleException}
     * makes of its failure, as the synchronous handling of the message does.
     */
    @SuppressWarnings("unchecked")
    static Future<Message.Response> respond(Future<ResultMessage> processed,
                                            Function<ResultMessage, Message.Response> afterProcess,
                                            Function<Exception, Message.Response> handleException)
    {
        Future<Message.Response> response = AsyncRequest.map(processed, result -> {
            try
            {
                return afterProcess.apply(result);
            }
            catch (Throwable t)
            {
                result.release();
                throw t;
            }
        });
        if (response instanceof AsyncRequest)
        {
            ((AsyncRequest<Message.Response>) response).start(failure -> {
                if (failure instanceof Error)
                    throw (Error) failure;
                return handleException.apply((Exception) failure);
            });
        }
        return response;
    }
}
