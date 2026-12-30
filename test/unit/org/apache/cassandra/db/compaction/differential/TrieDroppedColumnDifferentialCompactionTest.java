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

package org.apache.cassandra.db.compaction.differential;

import java.util.Collection;
import java.util.List;

import org.junit.runners.Parameterized;

/** The scenarios of {@link DroppedColumnDifferentialCompactionTest} with trie sstables, written as such and converted from BTI ones. */
public class TrieDroppedColumnDifferentialCompactionTest extends DroppedColumnDifferentialCompactionTest
{
    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "bti" }, new Object[]{ "trie" });
    }

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    /** Equal keys have the same bytes in trie sstables, as in trie memtables. */
    @Override
    public String createTable(String query)
    {
        return super.createTable(query.replace("memtable = 'skiplist'", "memtable = 'trie'"));
    }
}
