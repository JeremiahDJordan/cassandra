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
     * @return false if the index holds no key greater than these when they are added, so the following keys don't
     * need to be added
     */
    boolean add(List<PrimaryKey> keys);

    /**
     * Whether any of the added keys was in the key range of the index.
     */
    boolean hasKeys();

    /**
     * Returns the added keys that are in the index, in score order.
     */
    CloseableIterator<PrimaryKeyWithSortKey> orderResults() throws IOException;
}
