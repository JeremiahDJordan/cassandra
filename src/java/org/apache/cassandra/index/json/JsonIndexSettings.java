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

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.utils.FBUtilities;

/**
 * What can be set for all JSON indexes of a keyspace. The options of an index come before it.
 */
public interface JsonIndexSettings
{
    /** The same for all keyspaces, as the system properties of this node say. */
    JsonIndexSettings OF_NODE = new JsonIndexSettings() {};

    /**
     * Asked at each write. Other nodes can have other limits, as only the coordinator of a write applies them.
     *
     * @return {@link DocumentLimits#ofWrites} for the documents that are written to the keyspace
     */
    default DocumentLimits documentLimits(String keyspace)
    {
        return DocumentLimits.write();
    }

    static JsonIndexSettings fromProperty()
    {
        String name = CassandraRelevantProperties.JSON_INDEX_SETTINGS_CLASS.getString();
        return name.isEmpty() ? OF_NODE : FBUtilities.construct(name, "JSON index settings");
    }

    /**
     * Called at the start of a node, as otherwise the first JSON index would find it out.
     *
     * @throws ConfigurationException if a system property for the indexes isn't valid
     */
    static void validateProperties()
    {
        DocumentLimits.ofNode();
        fromProperty();
    }
}
