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
package org.apache.cassandra.cql3.restrictions;

import java.util.List;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.TableMetadata;

public interface ExternalRestriction
{
    public void addToRowFilter(RowFilter.Builder filter, TableMetadata table, QueryOptions options);

    /**
     * Adds all functions (native and user-defined) used by any component of the restriction to the specified list.
     *
     * @param functions the list to add to
     */
    default void addFunctionsTo(List<Function> functions)
    {
    }

    /**
     * @param annOptions of the query, for a restriction that also gives its order
     */
    default void addToRowFilter(RowFilter.Builder filter, TableMetadata table, QueryOptions options, ANNOptions annOptions)
    {
        addToRowFilter(filter, table, options);
    }

    /**
     * Returns whether this restriction would need filtering if the specified index group were used.
     *
     * @param indexGroup an index group
     * @return {@code true} if this would need filtering if {@code indexGroup} were used, {@code false} otherwise
     */
    public boolean needsFiltering(Index.Group indexGroup);
}
