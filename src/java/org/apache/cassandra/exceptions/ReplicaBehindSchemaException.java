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

package org.apache.cassandra.exceptions;

import org.apache.cassandra.schema.TableMetadata;

/**
 * A write to a table that this node received from a sender with a later version of the table's schema than its own.
 * The node can't decode such a write with its version of the table (a frozen UDT can have a field it didn't know),
 * so it refuses it, also once it has caught up with the schema, and the sender's hint delivers it again.
 */
public class ReplicaBehindSchemaException extends RuntimeException
{
    public ReplicaBehindSchemaException(TableMetadata table)
    {
        this(table, null);
    }

    public ReplicaBehindSchemaException(TableMetadata table, Throwable cause)
    {
        super(String.format("Replica was behind on the schema of %s.%s when it received the write", table.keyspace, table.name), cause);
    }
}
