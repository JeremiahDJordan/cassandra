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

import java.util.Set;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.schema.IndexMetadata;

/**
 * The plan of a command that needs an index which this node couldn't create. It keeps the index of the command for the
 * serializer, but this node can neither execute nor coordinate the command.
 */
public class UnavailableIndexQueryPlan implements Index.QueryPlan
{
    private final IndexMetadata commandIndex;
    private final String unavailableIndex;
    private final RowFilter rowFilter;

    UnavailableIndexQueryPlan(IndexMetadata commandIndex, String unavailableIndex, RowFilter rowFilter)
    {
        this.commandIndex = commandIndex;
        this.unavailableIndex = unavailableIndex;
        this.rowFilter = rowFilter;
    }

    @Override
    public Set<Index> getIndexes()
    {
        throw new IndexNotAvailableException(unavailableIndex);
    }

    @Override
    public IndexMetadata getIndexMetadata()
    {
        return commandIndex;
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command)
    {
        throw new IndexNotAvailableException(unavailableIndex);
    }

    @Override
    public RowFilter postIndexQueryFilter()
    {
        return rowFilter;
    }

    @Override
    public boolean isTopK()
    {
        for (RowFilter.Expression expression : rowFilter)
            if (expression.operator() == Operator.ANN)
                return true;
        return false;
    }
}
