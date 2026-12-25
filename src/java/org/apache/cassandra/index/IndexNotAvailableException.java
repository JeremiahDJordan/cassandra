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

package org.apache.cassandra.index;

import org.apache.cassandra.exceptions.InternalRequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Thrown if a secondary index is not currently available.
 */
public final class IndexNotAvailableException extends RuntimeException implements InternalRequestExecutionException
{
    /**
     * Creates a new <code>IndexNotAvailableException</code> for the specified index.
     * @param index the index
     */
    public IndexNotAvailableException(Index index)
    {
        this(index.getIndexMetadata().name);
    }

    public IndexNotAvailableException(String indexName)
    {
        super(String.format("The secondary index '%s' is not yet available", indexName));
    }

    /**
     * Creates a new <code>IndexNotAvailableException</code> for a read of the specified table that needs an index
     * that this node doesn't know yet.
     * @param table the table
     */
    public IndexNotAvailableException(TableMetadata table)
    {
        super(String.format("The secondary index needed by the query on %s.%s is not yet available", table.keyspace, table.name));
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.INDEX_NOT_AVAILABLE;
    }
}
