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

package org.apache.cassandra.index.sai.utils;

import java.io.IOException;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.utils.CloseableIterator;

/**
 * Receives the primary keys matching the non-ordering predicates of a query in batches, in primary key order, and
 * orders those found in one sstable index segment or memtable index by score, without keeping every key.
 */
public interface OrderingCollector
{
    /**
     * Adds the next keys, in primary key order and greater than the keys added before. Keys that aren't in the index
     * are ignored.
     *
     * @param nextKey the key that follows these keys, or null if there is none
     * @return false if the following keys don't need to be added: the index holds no key greater than these, or the
     * collector stops taking keys to search the whole index instead (see {@link #orderResults()})
     */
    boolean add(List<PrimaryKey> keys, @Nullable PrimaryKey nextKey);

    /**
     * Whether any of the added keys was in the key range of the index.
     */
    boolean hasKeys();

    /**
     * Returns the added keys that are in the index, in score order. If the collector stopped taking keys to search the
     * whole index, it returns rows of the index that weren't added, which the query has to post-filter.
     */
    CloseableIterator<PrimaryKeyWithSortKey> orderResults() throws IOException;
}
