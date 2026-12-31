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

package org.apache.cassandra.index.sai.virtual;

import java.util.function.BiConsumer;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.AttachedIndex;
import org.apache.cassandra.schema.Schema;

final class AttachedIndexes
{
    private AttachedIndexes()
    {
    }

    /**
     * @param action gets each attached index of the user keyspaces with its table
     */
    static void forEach(BiConsumer<ColumnFamilyStore, AttachedIndex> action)
    {
        for (String ks : Schema.instance.getUserKeyspaces())
        {
            Keyspace keyspace = Schema.instance.getKeyspaceInstance(ks);
            // it is being dropped
            if (keyspace == null)
                continue;

            for (ColumnFamilyStore cfs : keyspace.getColumnFamilyStores())
            {
                for (Index index : cfs.indexManager.listIndexes())
                {
                    if (index instanceof AttachedIndex)
                        action.accept(cfs, (AttachedIndex) index);
                }
            }
        }
    }
}
