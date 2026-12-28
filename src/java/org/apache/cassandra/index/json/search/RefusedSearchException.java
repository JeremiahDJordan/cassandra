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

import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.InternalRequestExecutionException;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * A node doesn't do a search, or stops it, to protect itself. The client gets the reason, and no other replica is asked
 * for the same.
 * <p>
 * Not a {@link org.apache.cassandra.db.RejectException}: a read that collects warnings answers one of these without rows.
 */
public abstract class RefusedSearchException extends RuntimeException implements InternalRequestExecutionException
{
    private static final Logger logger = LoggerFactory.getLogger(RefusedSearchException.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    protected RefusedSearchException(String message)
    {
        super(message);
    }

    protected abstract Counter metric();

    /**
     * To be called once when this is the answer of the node, as a search can also go on in another way. The log message
     * is limited to one in a minute.
     */
    @Override
    public boolean report()
    {
        metric().inc();
        noSpamLogger.warn("Refused a search on a JSON index: {}", getMessage());
        return true;
    }
}
