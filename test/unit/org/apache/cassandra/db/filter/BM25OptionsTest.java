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

import org.junit.Test;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link BM25Options} in the {@link ReadCommand} of a query.
 */
public class BM25OptionsTest extends SAITester
{
    private static final String QUERY = "SELECT * FROM %s ORDER BY v BM25 OF 'red green' LIMIT 10";

    @Test
    public void testToCQLString()
    {
        createIndexedTable();

        assertThat(command("").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        assertThat(command(" WITH bm25_options = {'operator': 'AND'}").toCQLString(Redaction.NONE)).doesNotContain("bm25_options");
        for (String options : new String[]{ "{'operator': 'OR'}", "{'minimum_should_match': '2'}", "{'minimum_should_match': '75%'}" })
        {
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.NONE)).endsWith("WITH bm25_options = " + options);
            assertThat(command(" WITH bm25_options = " + options).toCQLString(Redaction.REDACT)).endsWith("WITH bm25_options = " + options);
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
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
    }

    private ReadCommand command(String options)
    {
        return parseReadCommand(QUERY + options.replace("%", "%%"));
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
}
