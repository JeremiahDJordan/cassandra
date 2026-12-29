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

package org.apache.cassandra.index.json.search;

import java.util.Map;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.RejectException;
import org.apache.cassandra.net.ParamType;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * An answer of a replica with what the coordinator learns besides it, as from other reads.
 */
final class ReplicaAnswer<T>
{
    private static final Logger logger = LoggerFactory.getLogger(ReplicaAnswer.class);

    final T answer;
    /** The warnings of the read, or the limit that has stopped it. */
    final Map<ParamType, Object> params;
    final long elapsedNanos;

    private ReplicaAnswer(T answer, Map<ParamType, Object> params, long elapsedNanos)
    {
        this.answer = answer;
        this.params = params;
        this.elapsedNanos = elapsedNanos;
    }

    /**
     * Has to be called in the thread that reads.
     *
     * @param isTrackingWarnings whether the coordinator learns from the params that a limit has stopped the read
     * @param nothing the answer in that case
     */
    static <T> ReplicaAnswer<T> of(Supplier<T> read, boolean isTrackingWarnings, T nothing)
    {
        MessageParams.reset();
        long started = nanoTime();
        T answer;
        try
        {
            answer = read.get();
        }
        catch (RejectException e)
        {
            // an answer without rows is one only if it says why
            Map<ParamType, Object> params = MessageParams.copy();
            if (!isTrackingWarnings || !params.containsKey(ParamType.LOCAL_READ_SIZE_FAIL) && !params.containsKey(ParamType.ROW_INDEX_READ_SIZE_FAIL))
                throw e;
            logger.error(e.getMessage());
            answer = nothing;
        }
        return new ReplicaAnswer<>(answer, MessageParams.copy(), nanoTime() - started);
    }
}
