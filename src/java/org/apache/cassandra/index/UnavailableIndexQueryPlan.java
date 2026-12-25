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

import javax.annotation.Nullable;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The plan of a command from another node that needs an index which this node doesn't know or goes without. It keeps the
 * index of the command for the serializer, but this node can neither execute nor coordinate the command.
 */
public class UnavailableIndexQueryPlan implements Index.QueryPlan
{
    private final TableMetadata table;
    @Nullable
    private final IndexMetadata commandIndex;
    @Nullable
    private final String unavailableIndex;
    private final RowFilter rowFilter;

    /**
     * @param commandIndex the index that the command names, or null if this node doesn't know it
     * @param unavailableIndex the index that this node goes without, or null if this node doesn't know the index it needs
     */
    public UnavailableIndexQueryPlan(TableMetadata table, @Nullable IndexMetadata commandIndex, @Nullable String unavailableIndex, RowFilter rowFilter)
    {
        this.table = table;
        this.commandIndex = commandIndex;
        this.unavailableIndex = unavailableIndex;
        this.rowFilter = rowFilter;
    }

    @Override
    public Set<Index> getIndexes()
    {
        throw indexNotAvailable();
    }

    @Override
    @Nullable
    public IndexMetadata getIndexMetadata()
    {
        return commandIndex;
    }

    @Override
    public Index.Searcher searcherFor(ReadCommand command)
    {
        throw indexNotAvailable();
    }

    private IndexNotAvailableException indexNotAvailable()
    {
        return unavailableIndex == null ? new IndexNotAvailableException(table) : new IndexNotAvailableException(unavailableIndex);
    }

    @Override
    public RowFilter postIndexQueryFilter()
    {
        return rowFilter;
    }

    @Override
    public boolean isTopK()
    {
        return rowFilter.hasOrdering();
    }

    public boolean isSAI()
    {
        return commandIndex != null && StorageAttachedIndex.isStorageAttachedIndexClass(commandIndex.getIndexClassName());
    }
}
