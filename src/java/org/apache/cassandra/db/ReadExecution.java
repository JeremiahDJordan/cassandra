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

package org.apache.cassandra.db;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.QueryCancelledException;

/**
 * Runs a read on this node, for its own coordinator or for that of another node.
 */
public interface ReadExecution
{
    /**
     * @param iterator what the read has found, which this has to consume
     */
    ReadResponse createResponse(ReadCommand command, UnfilteredPartitionIterator iterator, RepairedDataInfo repairedDataInfo);

    /**
     * Called when a read that tracks warnings has passed a threshold, which can also happen in {@link #createResponse}.
     * The read is closed then, and {@link #execute} returns an empty response.
     */
    void onRejection(RejectException rejection);

    /**
     * To be called in the thread that sends the response, after the monitoring time of the command is set.
     * <p>
     * The empty response after {@link #onRejection} looks like that of a read without rows. Only the {@link MessageParams}
     * tell the coordinator that the read has failed, so they have to go with it.
     *
     * @return {@code null} if the read was cancelled because it took too long
     */
    @Nullable
    default ReadResponse execute(ReadCommand command, boolean trackRepairedData)
    {
        try (ReadExecutionController controller = command.executionController(trackRepairedData);
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return createResponse(command, iterator, controller.getRepairedDataInfo());
        }
        catch (RejectException e)
        {
            // too many tombstones are always a failure, as they aren't among the params of the response
            if (!command.isTrackingWarnings() || e instanceof TombstoneOverwhelmingException)
                throw e;

            onRejection(e);
            return command.createEmptyResponse();
        }
        catch (QueryCancelledException e)
        {
            ReadCommand.logger.debug("Query cancelled (timeout)", e);
            Preconditions.checkState(!command.isCompleted(), "Read marked as completed despite being aborted by timeout to table %s", command.metadata());
            return null;
        }
    }
}
