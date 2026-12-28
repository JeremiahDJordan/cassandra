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

package org.apache.cassandra.index.json;

import java.io.IOException;
import java.util.List;

/**
 * The keys of the rows that the filter of a query may let through, in all sstables and memtables of this node, for a search in another
 * index of the table. They are candidates, whose rows have to be read. For one thread.
 */
public interface FilteredKeys extends RowKey.Source
{
    /**
     * @return how many documents there are, counted in the same way
     */
    long documents() throws IOException;

    /**
     * Doesn't change what {@link #next} gives.
     *
     * @param keys ascending. Those of one call can be before those of the call before it
     * @return those whose rows may match, in the same order. A key stays if only its row can tell
     */
    List<RowKey> retain(List<RowKey> keys) throws IOException;
}
