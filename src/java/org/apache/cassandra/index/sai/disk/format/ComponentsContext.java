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

package org.apache.cassandra.index.sai.disk.format;

import java.nio.ByteOrder;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.schema.IndexMetadata;

/**
 * What {@link IndexDescriptor} and {@link IndexComponents} need to know of the index that per-index components are of.
 * It is a key of maps, so an index has one that is equal to no other.
 */
public interface ComponentsContext
{
    String getIndexName();

    /**
     * @return what tells the names of the index's temporary files from those of the other indexes on the SSTable
     */
    String temporaryFileName();

    /**
     * @return the definition of the index, which its completion markers hold a digest of
     */
    @Nullable
    IndexMetadata getIndexMetadata();

    /**
     * @return the types that the components of the index can have in the version
     */
    Set<IndexComponentType> perIndexComponentTypes(Version version);

    ByteOrder byteOrderFor(IndexComponentType component, Version version);

    /**
     * @return whether the components have the positions of the words, which only some versions can
     */
    default boolean hasPositions()
    {
        return false;
    }

    /**
     * @return whether the index analyzes the values of map entries, see {@link IndexDefinitionDigest}
     */
    default boolean isAnalyzedMapEntries()
    {
        return false;
    }
}
