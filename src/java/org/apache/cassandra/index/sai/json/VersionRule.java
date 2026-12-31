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

package org.apache.cassandra.index.sai.json;

import org.apache.cassandra.index.sai.disk.json.KeyedRows;

/** Compares two parts of the same row. */
interface VersionRule
{
    enum Relation
    {
        FIRST_REPLACES_SECOND, SECOND_REPLACES_FIRST, DIVIDED,
        /** Each has a part of the row, and all that a search needs is that there is another one. */
        BOTH_PARTS
    }

    interface Version
    {
        long timestamp();

        long hash();

        boolean isDeletion();
    }

    Relation compare(Version first, Version second);

    /**
     * For rows of which each version can have other columns. Only for memtables, as {@link SharedRows} compares segments. The rows of a pair that
     * {@link VersionPairs.InMemory} marks are then those that the other one has, too.
     */
    static Relation parts(Version first, Version second)
    {
        return Relation.BOTH_PARTS;
    }

    static Relation documents(Version first, Version second)
    {
        if (first.timestamp() > second.timestamp() || first.timestamp() == second.timestamp() && first.isDeletion())
            return Relation.FIRST_REPLACES_SECOND;
        if (first.timestamp() < second.timestamp() || second.isDeletion())
            return Relation.SECOND_REPLACES_FIRST;
        // Only the read can decide between documents with the same write time, even when their hashes agree.
        return Relation.DIVIDED;
    }

    final class Document implements Version
    {
        private long timestamp;
        private long hash;

        Document set(long timestamp, long hash)
        {
            this.timestamp = timestamp;
            this.hash = hash;
            return this;
        }

        @Override
        public long timestamp()
        {
            return timestamp;
        }

        @Override
        public long hash()
        {
            return hash;
        }

        @Override
        public boolean isDeletion()
        {
            return hash == KeyedRows.DELETION;
        }
    }
}
