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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link BM25Options} and {@link RowFilter.MultiColumnBm25Expression} in {@link ReadCommand}.
 */
public class BM25OptionsTest extends SAITester
{
    private static final String QUERY = "SELECT * FROM %s ORDER BY v BM25 OF 'red green' LIMIT 10";
    private static final String MULTI_QUERY = "SELECT * FROM %s ORDER BY (v ^ 2.0, v2) BM25 OF 'red green' LIMIT 10";

    @Before
    public void setUpVersion()
    {
        SAIUtil.setCurrentVersion(Version.ED);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testToCQLString() throws Throwable
    {
        createIndexedTable();

        assertThat(command("").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {'operator': 'AND'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'best_fields'}");
        assertInvalidMessage("bm25_options type is only supported for multi-column BM25 ordering",
                             QUERY + " WITH bm25_options = {'type': 'cross_fields'}");

        for (String options : new String[]{ "{'operator': 'OR'}",
                                            "{'minimum_should_match': '2'}",
                                            "{'minimum_should_match': '75%'}" })
        {
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
        }

        assertThat(multiCommand("").toCQLString(Redaction.NONE)).contains("ORDER BY (v ^ 2.0, v2) BM25 OF 'red g...");
        assertThat(multiCommand("").toCQLString(Redaction.REDACT)).contains("ORDER BY (v ^ 2.0, v2) BM25 OF ?");
        assertThat(multiCommand(" WITH bm25_options = {'type': 'best_fields'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        for (String options : new String[]{ "{'type': 'cross_fields'}",
                                            "{'operator': 'OR', 'type': 'cross_fields'}",
                                            "{'minimum_should_match': '2', 'type': 'cross_fields'}" })
        {
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(multiCommand(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
        }
    }

    @Test
    public void testTransport() throws Exception
    {
        createIndexedTable();

        assertThat(command("").rowFilter().bm25Options).isEqualTo(BM25Options.NONE);
        assertTransport("{}", BM25Options.NONE);
        assertTransport("{'operator': 'AND'}", BM25Options.NONE);
        BM25Options or = command(" WITH bm25_options = {'operator': 'OR'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'or'}", or);
        assertTransport("{'minimum_should_match': '1'}", or);
        BM25Options two = command(" WITH bm25_options = {'minimum_should_match': '2'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'OR', 'minimum_should_match': 2}", two);
        BM25Options percentage = command(" WITH bm25_options = {'minimum_should_match': '2%'}").rowFilter().bm25Options;
        assertTransport("{'operator': 'OR', 'minimum_should_match': '2%'}", percentage);

        assertThat(two).isNotEqualTo(or).isNotEqualTo(percentage).isNotEqualTo(BM25Options.NONE);
        assertThat(or).isNotEqualTo(BM25Options.NONE);

        assertMultiTransport("{'type': 'best_fields'}", BM25Options.NONE);
        BM25Options cross = multiCommand(" WITH bm25_options = {'type': 'cross_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'type': 'CROSS_FIELDS'}", cross);
        BM25Options orCross = multiCommand(" WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}").rowFilter().bm25Options;
        assertMultiTransport("{'operator': 'or', 'type': 'cross_fields'}", orCross);
        assertThat(cross).isNotEqualTo(BM25Options.NONE).isNotEqualTo(orCross);
    }

    @Test
    public void testMultiColumnWireValidationAndVersionGate() throws Exception
    {
        createIndexedTable();
        TableMetadata table = currentTableMetadata();

        ReadCommand multiCmd = multiCommand(" WITH bm25_options = {'operator': 'OR', 'type': 'cross_fields'}");
        List<RowFilter.Expression> exprs = multiCmd.rowFilter().expressions();
        assertThat(exprs).hasSize(1);
        assertThat(exprs.get(0)).isInstanceOf(RowFilter.MultiColumnBm25Expression.class);

        // VERSION_DS_23 must refuse both multi-column BM25 and cross_fields.
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertThatThrownBy(() -> ReadCommand.serializer.serialize(multiCmd, out, MessagingService.VERSION_DS_23))
                .hasMessageContaining("DS 24");
        }
        ReadCommand defaultTypeMulti = multiCommand("");
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertThatThrownBy(() -> ReadCommand.serializer.serialize(defaultTypeMulti, out, MessagingService.VERSION_DS_23))
                .hasMessageContaining("DS 24");
        }

        // Duplicate column names on the wire must be rejected.
        ColumnMetadata v = table.getColumn(ByteBufferUtil.bytes("v"));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writeRawMultiBm25Wire(out, v, v, 2.0f, 1.0f, ByteBufferUtil.bytes("hello"));
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, MessagingService.VERSION_DS_24, table, null))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Duplicate column");
            }
        }

        // Out-of-bounds weights on the wire must be rejected.
        ColumnMetadata v2 = table.getColumn(ByteBufferUtil.bytes("v2"));
        for (float badWeight : new float[]{ 0.0f, -1.0f, 0.009f, 100.01f, Float.NaN, Float.POSITIVE_INFINITY })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                writeRawMultiBm25Wire(out, v, v2, badWeight, 1.0f, ByteBufferUtil.bytes("hello"));
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, MessagingService.VERSION_DS_24, table, null))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("Invalid BM25 column weight");
                }
            }
        }
    }

    private static void writeRawMultiBm25Wire(DataOutputBuffer out,
                                              ColumnMetadata first,
                                              ColumnMetadata second,
                                              float firstWeight,
                                              float secondWeight,
                                              ByteBuffer queryValue) throws IOException
    {
        out.writeByte(RowFilter.Expression.Kind.MULTI_BM25.getVal());
        ByteBufferUtil.writeWithShortLength(first.name.bytes, out);
        Operator.BM25.writeTo(out);
        ByteBufferUtil.writeWithShortLength(queryValue, out);
        out.writeUnsignedVInt32(2);
        out.writeFloat(firstWeight);
        ByteBufferUtil.writeWithShortLength(second.name.bytes, out);
        out.writeFloat(secondWeight);
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, v2 text) WITH allow_multi_column_bm25 = true");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v2) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
    }

    private ReadCommand command(String options)
    {
        return parseReadCommand(QUERY + options.replace("%", "%%"));
    }

    private ReadCommand multiCommand(String options)
    {
        return parseReadCommand(MULTI_QUERY + options.replace("%", "%%"));
    }

    private void assertTransport(String options, BM25Options expected) throws Exception
    {
        ReadCommand command = command(" WITH bm25_options = " + options);
        assertThat(command.rowFilter().bm25Options).isEqualTo(expected).hasSameHashCodeAs(expected);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_23);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThat(ReadCommand.serializer.deserialize(in, MessagingService.VERSION_DS_23).rowFilter().bm25Options).isEqualTo(expected);
            }
        }
    }

    private void assertMultiTransport(String options, BM25Options expected) throws Exception
    {
        ReadCommand command = multiCommand(" WITH bm25_options = " + options);
        assertThat(command.rowFilter().bm25Options).isEqualTo(expected).hasSameHashCodeAs(expected);
        assertThat(command.rowFilter().expressions()).hasSize(1);
        assertThat(command.rowFilter().expressions().get(0)).isInstanceOf(RowFilter.MultiColumnBm25Expression.class);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_24);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                ReadCommand deserialized = ReadCommand.serializer.deserialize(in, MessagingService.VERSION_DS_24);
                assertThat(deserialized.rowFilter().bm25Options).isEqualTo(expected);
                assertThat(deserialized.rowFilter().expressions()).hasSize(1);
                assertThat(deserialized.rowFilter().expressions().get(0)).isEqualTo(command.rowFilter().expressions().get(0));
            }
        }
    }
}
