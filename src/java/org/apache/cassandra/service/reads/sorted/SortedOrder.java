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

import javax.annotation.Nullable;

import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.IndexMetadata;

/**
 * The order of a sorted read, by which each replica and the coordinator give a row the same place.
 */
public interface SortedOrder
{
    /**
     * @return where the row is, by the values that it has at the given time, or {@code null} if this order leaves it out
     */
    @Nullable
    SortedPlace place(RowKey key, Row row, long nowInSec);

    /**
     * @throws RuntimeException if no row can have this place
     */
    void validate(SortedPlace place);

    /**
     * @return the index by which the rows are ordered
     */
    IndexMetadata index();
}
