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
import java.util.HashSet;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsonExpressionTest extends JsonCQLTester
{
    private static final long NOW = 1_000;

    private String index;

    private JsonExpression expression(String text)
    {
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE expr(" + index + ", '" + text + "')");
        assertThat(command).isInstanceOf(PartitionRangeReadCommand.class);
        return AbstractJsonIndex.expression(command);
    }

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
    }

    /**
     * What a read that has to be reconciled is given: nothing is purged.
     */
    @Test
    public void testRowsThatAreNotPurged()
    {
        createTableWithIndex();
        TableMetadata table = currentTableMetadata();
        ColumnMetadata doc = table.getColumn(ByteBufferUtil.bytes("doc"));
        ColumnMetadata note = table.getColumn(ByteBufferUtil.bytes("note"));
        DecoratedKey key = table.partitioner.decorateKey(ByteBufferUtil.bytes("a"));
        for (String text : new String[]{ "{}", "{\"filter\": {}, \"sort\": {\"price\": 1}}", "{\"filter\": {\"price\": 1}, \"sort\": {\"price\": 1}}",
                                         "{\"filter\": {\"status\": {\"$ne\": \"new\"}}}", "{\"filter\": {\"$not\": {\"status\": \"new\"}}}",
                                         "{\"filter\": {\"_id\": \"a\"}}" })
        {
            JsonExpression expression = expression(text);
            Cell<?> tombstone = BufferCell.tombstone(doc, 1, NOW - 10);
            Cell<?> expired = BufferCell.expiring(doc, 1, 10, NOW - 10, ByteBufferUtil.bytes("{\"price\": 1}"));
            Cell<?> other = BufferCell.live(note, 1, ByteBufferUtil.bytes("x"));
            for (Cell<?> cell : new Cell<?>[]{ tombstone, expired, other })
            {
                Row row = BTreeRow.singleCellRow(Clustering.EMPTY, cell);
                assertThat(expression.isSatisfiedBy(table, key, row, NOW)).as(text + ' ' + cell).isFalse();
                assertThat(expression.place(RowKey.of(key), row, NOW)).as(text + ' ' + cell).isNull();
            }

            Cell<?> live = BufferCell.live(doc, 1, ByteBufferUtil.bytes("{\"price\": 1}"));
            Cell<?> expiring = BufferCell.expiring(doc, 1, 11, NOW - 10, ByteBufferUtil.bytes("{\"price\": 1}"));
            for (Cell<?> cell : new Cell<?>[]{ live, expiring })
                assertThat(expression.isSatisfiedBy(table, key, BTreeRow.singleCellRow(Clustering.EMPTY, cell), NOW)).as(text + ' ' + cell).isTrue();
        }
    }

    @Test
    public void testFilterKeys()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, brand'}");
        String filter = "{\"filter\": {\"a\": 1, \"title\": {\"$match\": \"red\"}}";
        ByteBuffer key = expression(filter + '}').filterKey();
        for (String same : new String[]{ filter + ", \"sort\": {\"n\": 1}}", filter + ", \"sort\": {\"title\": \"red\"}}", "{\"sort\": {\"brand\": \"x\"}, " + filter.substring(1) + '}' })
            assertThat(expression(same).filterKey()).as(same).isEqualTo(key);
        Set<ByteBuffer> others = new HashSet<>();
        String[] filters = { "{\"a\": 1, \"title\": {\"$match\": \"blue\"}}", "{\"a\": 1, \"brand\": {\"$match\": \"red\"}}", "{\"a\": 1, \"title\": \"red\"}", "{\"a\": 2, \"title\": {\"$match\": \"red\"}}",
                             "{\"a\": {\"$gt\": 1}}", "{\"a\": {\"$gte\": 1}}", "{\"a\": \"" + "x".repeat(2000) + "\"}", "{\"a\": \"" + "x".repeat(2000) + "y\"}",
                             "{\"_id\": \"a\"}", "{\"_id\": \"b\"}", "{\"_id\": {\"$ne\": \"a\"}}" };
        for (String other : filters)
            others.add(expression("{\"filter\": " + other + '}').filterKey());
        others.add(key);
        assertThat(others).hasSize(filters.length + 1);
    }

    @Test
    public void testNameWithoutTheIndex()
    {
        createTableWithIndex();
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"price\": 1}}')");
        assertThat(command.name()).contains("expr(" + index);
        dropIndex("DROP INDEX %s." + index);
        assertThat(command.name()).contains("expr(" + index);
        dropTable("DROP TABLE %s");
        assertThat(command.name()).contains("expr(" + index);
    }

    /**
     * A replica makes the expression while it reads a message, and must not fail there.
     */
    @Test
    public void testInvalidTextFailsWhenItIsUsed()
    {
        createTableWithIndex();
        AbstractJsonIndex jsonIndex = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        for (String text : new String[]{ "", "not JSON", "{\"filter\": {\"a\": {\"$foo\": 1}}}" })
        {
            JsonExpression expression = jsonIndex.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes(text));
            assertThatThrownBy(expression::query).as(text).isInstanceOf(InvalidRequestException.class);
            assertThatThrownBy(expression::conditions).as(text).isInstanceOf(InvalidRequestException.class);
        }
    }
}
