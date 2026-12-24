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

package org.apache.cassandra.schema;

import java.io.IOException;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.FunctionResolver;
import org.apache.cassandra.cql3.functions.ScalarFunction;
import org.apache.cassandra.cql3.functions.masking.ColumnMask;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class DroppedColumnSerializerTest
{
    private static final Version VERSION = NodeVersion.CURRENT_METADATA_VERSION;

    static
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testDroppedTupleTypesRoundTrip() throws IOException
    {
        TupleType frozenTuple = new TupleType(List.of(Int32Type.instance, UTF8Type.instance), false);
        TupleType nonFrozenTuple = new TupleType(List.of(Int32Type.instance, frozenTuple, ListType.getInstance(Int32Type.instance, false)), true);
        for (AbstractType<?> type : List.of(frozenTuple, nonFrozenTuple, ListType.getInstance(frozenTuple, true)))
        {
            DroppedColumn dropped = new DroppedColumn(ColumnMetadata.droppedColumn("ks", "tbl", ColumnIdentifier.getInterned("v", false), type, ColumnMetadata.Kind.REGULAR, null), 1000);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                DroppedColumn.serializer.serialize(dropped, out, VERSION);
                assertEquals(out.getLength(), DroppedColumn.serializer.serializedSize(dropped, VERSION));
                try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
                {
                    assertEquals(dropped, DroppedColumn.serializer.deserialize(in, Types.none(), UserFunctions.none(), VERSION));
                }
            }
        }
    }

    @Test
    public void testFrozenTupleWrittenAsCQL() throws IOException
    {
        // a frozen tuple is written as tuple<...>, as CQL syntax spells it and as earlier releases wrote it
        TupleType type = new TupleType(List.of(Int32Type.instance, Int32Type.instance), false);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeLong(1000);
            ColumnMetadata.serializer.serialize(ColumnMetadata.regularColumn("ks", "tbl", "v", type, ColumnMetadata.NO_UNIQUE_ID), out, VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                DroppedColumn dropped = DroppedColumn.serializer.deserialize(in, Types.none(), UserFunctions.none(), VERSION);
                assertFalse(dropped.column.type.isMultiCell());
                assertEquals(type, dropped.column.type);
            }
        }
    }

    @Test
    public void testMaskWrittenByEarlierVersions() throws IOException
    {
        FunctionName name = FunctionName.nativeFunction("mask_null");
        ScalarFunction function = (ScalarFunction) FunctionResolver.get("ks", name, List.of(Int32Type.instance), null, null, null, UserFunctions.none());
        ColumnMetadata column = ColumnMetadata.regularColumn("ks", "tbl", "v", Int32Type.instance, ColumnMetadata.NO_UNIQUE_ID).withNewMask(new ColumnMask(function));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeLong(1000);
            ColumnMetadata.serializer.serialize(column, out, VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                assertFalse(DroppedColumn.serializer.deserialize(in, Types.none(), UserFunctions.none(), VERSION).column.isMasked());
            }
        }
    }
}
