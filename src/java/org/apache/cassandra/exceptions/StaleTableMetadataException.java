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

package org.apache.cassandra.exceptions;

import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Thrown when a statement was prepared against older metadata of a table than the current schema has. Replicas reject
 * reads built from such metadata, so the statement has to be prepared again.
 */
public class StaleTableMetadataException extends InvalidRequestException
{
    public StaleTableMetadataException(TableMetadata metadata)
    {
        super(String.format("The schema of %s changed after the statement was prepared", metadata));
    }

    public static void throwIfStale(TableMetadata metadata)
    {
        if (isStale(metadata))
            throw new StaleTableMetadataException(metadata);
    }

    public static boolean isStale(TableMetadata metadata)
    {
        // replicas don't compare the schema of system keyspaces, see ReadCommandVerbHandler#checkSchemaVersion
        if (SchemaConstants.isSystemKeyspace(metadata.keyspace))
            return false;

        TableMetadata current = Schema.instance.getTableMetadata(metadata.id);
        return current == null || current.epoch.isAfter(metadata.epoch);
    }
}
