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

package org.apache.cassandra.index.json.vector;

import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The column beside the document that {@code $vector} in a query means.
 */
public final class VectorColumn
{
    private VectorColumn()
    {
    }

    /**
     * @param name of the column, {@code null} for the only one of the table with vectors
     */
    public static ColumnMetadata target(TableMetadata table, @Nullable String name)
    {
        return name == null ? onlyColumn(table) : column(table, name);
    }

    /**
     * @throws InvalidRequestException if the table has no such column
     */
    public static ColumnMetadata column(TableMetadata table, String name)
    {
        for (ColumnMetadata column : table.regularColumns())
        {
            if (column.name.toString().equals(name) && isVector(column))
                return column;
        }
        throw new InvalidRequestException("The table has no regular column " + name + " of type vector<float, n>");
    }

    private static ColumnMetadata onlyColumn(TableMetadata table)
    {
        ColumnMetadata only = null;
        for (ColumnMetadata column : table.regularColumns())
        {
            if (!isVector(column))
                continue;
            if (only != null)
                throw new InvalidRequestException("$vector could be " + only.name + " or " + column.name + ": name one in the option vector_column of the JSON index");
            only = column;
        }
        if (only == null)
            throw new InvalidRequestException("A sort by $vector needs a column of type vector<float, n> beside the document");
        return only;
    }

    private static boolean isVector(ColumnMetadata column)
    {
        return column.type instanceof VectorType && ((VectorType<?>) column.type).elementType instanceof FloatType;
    }
}
