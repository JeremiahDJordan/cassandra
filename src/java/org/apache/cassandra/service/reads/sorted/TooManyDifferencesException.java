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

package org.apache.cassandra.service.reads.sorted;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * A page of a sorted query would need too many reads by key, because too many rows differ between the replicas.
 */
public final class TooManyDifferencesException extends ReadFailureException
{
    private static final Logger logger = LoggerFactory.getLogger(TooManyDifferencesException.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    public TooManyDifferencesException(ConsistencyLevel consistency, int blockFor, String range, int maxReads)
    {
        super("The replicas of the token range " + range + " differ in too many rows for a sorted query: a page may read " + maxReads +
              " of them by key. Repair the table",
              consistency, blockFor, blockFor, true, Collections.emptyMap());
    }

    /**
     * To be called when this is the answer to the client, whose driver can replace the text. An operator sees one in a minute.
     */
    public void report(TableMetadata table)
    {
        noSpamLogger.warn("Refused a sorted query on {}: {}", table, getMessage());
    }
}
