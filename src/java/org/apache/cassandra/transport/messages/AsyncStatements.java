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
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

/**
 * The statements of QUERY, EXECUTE and BATCH messages that may complete on the thread that receives a replica
 * response (see {@link org.apache.cassandra.service.StorageProxy#readAsync} and
 * {@link org.apache.cassandra.service.StorageProxy#mutateWithTriggersAsync}).
 */
final class AsyncStatements
{
    private AsyncStatements() {}

    /**
     * Whether to execute the given statement asynchronously. Query listeners (the audit and full query logs) and
     * the end of a tracing session may block, so they keep the statement on the request thread.
     */
    static boolean executesAsync(CQLStatement statement, boolean traceRequest)
    {
        if (traceRequest || QueryEvents.instance.hasListeners())
            return false;
        if (statement instanceof SelectStatement)
            return DatabaseDescriptor.getNativeTransportAsyncReadCompletionEnabled();
        // a custom query handler that completes reads asynchronously doesn't expect writes that way
        if (statement instanceof ModificationStatement || statement instanceof BatchStatement)
            return DatabaseDescriptor.getNativeTransportAsyncWriteCompletionEnabled()
                   && ClientState.getCQLQueryHandler().getClass() == QueryProcessor.class;
        return false;
    }

    /**
     * Returns the response that {@code afterProcess} makes of the processed result, or that {@code handleException}
     * makes of its failure, as the synchronous handling of the message does. If {@code trackable} (see
     * {@link Message.Request#isTrackable()}), the thread that makes the response also publishes the coordinator warnings
     * of the request, as the dispatcher does it only on the request thread.
     */
    static Future<Message.Response> respond(Future<ResultMessage> processed,
                                            Function<ResultMessage, Message.Response> afterProcess,
                                            Function<Exception, Message.Response> handleException,
                                            String completedTrace,
                                            boolean trackable)
    {
        // a statement that waited on this thread needs no promise
        if (processed.isDone())
        {
            try
            {
                Message.Response response = responseOf(processed.getNow(), processed.cause(), afterProcess, handleException);
                Tracing.trace(completedTrace);
                return ImmediateFuture.success(response);
            }
            catch (Throwable t)
            {
                return ImmediateFuture.failure(t);
            }
        }

        AsyncPromise<Message.Response> result = new AsyncPromise<>();
        processed.addCallback((processedResult, failure) -> {
            Message.Response response;
            try
            {
                response = responseOf(processedResult, failure, afterProcess, handleException);
            }
            catch (Throwable t)
            {
                if (trackable)
                    CoordinatorWarnings.doneQuietly();
                result.tryFailure(t);
                return;
            }

            if (trackable)
                CoordinatorWarnings.doneQuietly();
            try
            {
                Tracing.trace(completedTrace);
            }
            finally
            {
                result.trySuccess(response);
            }
        });
        // the thread that makes the response has the warnings
        CoordinatorWarnings.clearState();
        return result;
    }

    private static Message.Response responseOf(ResultMessage processed,
                                               Throwable failure,
                                               Function<ResultMessage, Message.Response> afterProcess,
                                               Function<Exception, Message.Response> handleException) throws Throwable
    {
        if (failure == null)
            return afterProcessOrHandle(processed, afterProcess, handleException);
        if (failure instanceof Exception)
            return handleException.apply((Exception) failure);
        throw failure;
    }

    private static Message.Response afterProcessOrHandle(ResultMessage processed,
                                                         Function<ResultMessage, Message.Response> afterProcess,
                                                         Function<Exception, Message.Response> handleException)
    {
        try
        {
            return afterProcess.apply(processed);
        }
        catch (Exception e)
        {
            if (processed != null)
                processed.release();
            return handleException.apply(e);
        }
        catch (Throwable t)
        {
            if (processed != null)
                processed.release();
            throw t;
        }
    }
}
