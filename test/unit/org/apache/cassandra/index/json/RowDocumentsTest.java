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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class RowDocumentsTest
{
    private static final ByteBuffer VALUE = UserType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2));

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * An sstable of another node has a field that the table of this one doesn't have yet.
     */
    @Test
    public void testTypeNewerThanThatOfTheTable() throws Throwable
    {
        UserType before = type(false, "x");
        UserType after = type(false, "x", "y");
        check(before, after, "c.y", BufferCell.live(column(after), 1, VALUE));
        check(ListType.getInstance(before, false), ListType.getInstance(after, false), "c.0.y",
              BufferCell.live(column(ListType.getInstance(after, false)), 1, CollectionSerializer.pack(List.of(VALUE), 1)));
        check(type(true, "x"), type(true, "x", "y"), "c.y",
              BufferCell.live(column(type(true, "x", "y")), 1, ByteBufferUtil.bytes(2), CellPath.create(ByteBufferUtil.bytes((short) 1))));
    }

    private static UserType type(boolean isMultiCell, String... fields)
    {
        List<FieldIdentifier> names = new ArrayList<>();
        List<AbstractType<?>> types = new ArrayList<>();
        for (String field : fields)
        {
            names.add(FieldIdentifier.forUnquoted(field));
            types.add(Int32Type.instance);
        }
        return new UserType("ks", ByteBufferUtil.bytes("t"), names, types, isMultiCell);
    }

    private static TableMetadata table(AbstractType<?> type)
    {
        return TableMetadata.builder("ks", "t").partitioner(Murmur3Partitioner.instance).addPartitionKeyColumn("id", Int32Type.instance).addRegularColumn("c", type).build();
    }

    private static ColumnMetadata column(AbstractType<?> type)
    {
        return table(type).getColumn(ByteBufferUtil.bytes("c"));
    }

    /**
     * @param path which is 2 in the row
     */
    private static void check(AbstractType<?> ofTable, AbstractType<?> ofRow, String path, BufferCell cell) throws InvalidExpressionException
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addCell(cell);
        Row row = builder.build();
        for (AbstractType<?> type : List.of(ofTable, ofRow))
        {
            TableMetadata table = table(type);
            DecoratedKey key = table.partitioner.decorateKey(ByteBufferUtil.bytes(1));
            RowDocument document = new RowDocuments(() -> table).documentOf(key, row);
            document.prepare(Set.of(), null).release();
            assertThat(document.matches(matcher("{\"filter\": {\"" + path + "\": 2}}"), key.getKey(), 0, words -> {})).isTrue();
        }
    }

    private static JsonMatcher matcher(String expression) throws InvalidExpressionException
    {
        QueryExpression query = QueryExpressionParser.parseStatement(ByteBufferUtil.bytes(expression), 100, Texts.NO_PATHS);
        return new JsonMatcher(new IdConditions(query, new IdType(Int32Type.instance, 100)), Texts.NO_PATHS);
    }
}
