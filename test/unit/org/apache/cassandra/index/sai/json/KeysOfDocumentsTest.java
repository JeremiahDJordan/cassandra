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

package org.apache.cassandra.index.sai.json;

import java.util.Random;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Documents with more words, or pieces of strings for patterns, than a client may write.
 */
public class KeysOfDocumentsTest extends JsonSAITester
{
    private static final String PIECES = "{'text_paths': 'body', 'index_analyzer': '{\"tokenizer\": {\"name\": \"ngram\", \"args\": {\"minGramSize\": \"2\", \"maxGramSize\": \"5\"}}}', 'query_analyzer': 'keyword'}";

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    private static String text(int characters, char first, int count)
    {
        Random random = new Random(1);
        StringBuilder text = new StringBuilder("start");
        for (int i = 0; i < characters; i++)
        {
            char next = (char) (first + random.nextInt(count));
            text.append(next == '"' || next == '\\' ? ' ' : next);
        }
        return text.toString();
    }

    private String createDocuments(String options)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        return createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + options);
    }

    @Test
    public void testWriteOfAClient()
    {
        String document = "{\"body\": \"" + text(400_000, ' ', 95) + "\"}";
        createDocuments(PIECES);
        String error = "Invalid document in column doc: it has more than 1000000 different words and pieces for patterns, counted up to the path 'body'";
        assertInvalidMessage(error, "INSERT INTO %s (id, doc) VALUES ('a', ?)", document);
        assertInvalidMessage(error, "BEGIN BATCH INSERT INTO %s (id, doc) VALUES ('b', '{}'); INSERT INTO " + KEYSPACE + '.' + currentTable() + " (id, doc) VALUES ('a', ?); APPLY BATCH", document);
        assertInvalidMessage(error, "BEGIN UNLOGGED BATCH INSERT INTO %s (id, doc) VALUES ('a', ?); APPLY BATCH", document);
        assertInvalidMessage(error, "INSERT INTO %s (id, doc) VALUES ('a', ?) IF NOT EXISTS", document);
        assertInvalidMessage(error, "UPDATE %s SET doc = ? WHERE id = 'a'", document);
        assertInvalidMessage(error, "INSERT INTO %s JSON ?", "{\"id\": \"a\", \"doc\": " + JsonUtils.writeAsJsonString(document) + '}');
        assertThat(execute("SELECT id FROM %s")).isEmpty();

        // as many characters, with few different pieces
        execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"body\": \"" + text(400_000, 'a', 4) + "\"}");

        createDocuments("{'pattern_paths': 'body'}");
        assertInvalidMessage(error, "INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"body\": \"" + text(1_300_000, '\u4e00', 20_000) + "\"}");
    }

    /**
     * The pieces are fewer than the limit, but long.
     */
    @Test
    public void testBytesOfTheWords()
    {
        createDocuments(PIECES.replace("\"2\"", "\"40\"").replace("\"5\"", "\"50\""));
        assertInvalidMessage("Invalid document in column doc: it has more than 32000000 bytes of different words and pieces for patterns, counted up to the path 'body'",
                             "INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"body\": \"" + text(80_000, ' ', 95) + "\"}");
    }

    /**
     * Neither the words nor the pieces for patterns are too many by themselves.
     */
    @Test
    public void testWordsAndPiecesTogether()
    {
        String document = "{\"body\": \"" + text(600_000, '\u4e00', 20_000) + "\"}";
        String words = PIECES.replace("\"2\"", "\"3\"").replace("\"5\"", "\"3\"");
        createDocuments(words.replace("{'text_paths'", "{'pattern_paths': 'body', 'text_paths'"));
        assertInvalidMessage("more than 1000000 different words", "INSERT INTO %s (id, doc) VALUES ('a', ?)", document);
        for (String options : new String[]{ words, "{'pattern_paths': 'body'}" })
        {
            createDocuments(options);
            execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", document);
        }
    }

    /**
     * The path is in the key of each piece, but doesn't count.
     */
    @Test
    public void testPiecesAtALongPath()
    {
        String path = "p".repeat(100);
        createDocuments("{'pattern_paths': '" + path + "'}");
        execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", "{\"" + path + "\": \"" + text(400_000, '\u4e00', 20_000) + "\"}");
    }

    /**
     * Hints, repairs and the other replicas of a write give an index its rows without a check, and so do the rows from before it.
     */
    @Test
    public void testDocumentsThatAreThere()
    {
        String document = "{\"body\": \"" + text(400_000, ' ', 95) + "\u4e00\u4e01\"}";
        String index = createDocuments(PIECES);
        new RowUpdateBuilder(currentTableMetadata(), 1, "a").clustering().add("doc", document).build().applyUnsafe();
        for (int i = 0; i < 3; i++)
        {
            for (String word : new String[]{ "start", "\u4e00\u4e01" })
                assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"query\":{\"match\":{\"body\":\"" + word + "\"}}}') LIMIT 5")).as(word).hasSize(1);
            if (i == 0)
                flush();
            else if (i == 1)
            {
                dropIndex("DROP INDEX %s." + index);
                index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + PIECES);
            }
        }
    }

    /**
     * Only a document that is long enough to reach the limit is analyzed before its write.
     */
    @Test
    public void testAnalysesOfAWrite() throws Throwable
    {
        assertAnalyzedTwiceFrom(20_000, PIECES);
        assertAnalyzedTwiceFrom(1_000_000, "{'text_paths': 'body', 'index_analyzer': 'english'}");
        assertAnalyzedTwiceFrom(500_000, "{'text_paths': 'body', 'pattern_paths': 'body'}");
        assertAnalyzedTwiceFrom(333_333, "{'text_paths': 'body', 'index_analyzer': 'english', 'typing_paths': 'body', 'pattern_paths': 'body'}");
    }

    private void assertAnalyzedTwiceFrom(int bytes, String options) throws Throwable
    {
        createDocuments(options);
        Injections.Counter analyses = Injections.newCounter("analyses")
                                                .add(InvokePointBuilder.newInvokePoint().onClass(TextPaths.class).onMethod("document", "JsonValue", "Runnable", "KeyCount"))
                                                .build();
        Injections.Counter parses = Injections.newCounter("parses")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(DocumentParser.class).onMethod("parse", "ByteBuffer", "int", "int"))
                                              .build();
        Injections.inject(analyses, parses);
        parses.reset();
        analyses.reset();
        String text = "ab \u00e9\u4e00 ";
        String document = "{\"body\": \"" + text.repeat(bytes / ByteBufferUtil.bytes(text).remaining() - 2);
        document += "x".repeat(bytes - 3 - ByteBufferUtil.bytes(document).remaining());
        execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", document + "\"}");
        assertThat(analyses.get()).as(options).isEqualTo(1);
        execute("INSERT INTO %s (id, doc) VALUES ('a', ?)", document + "x\"}");
        assertThat(analyses.get()).as(options).isEqualTo(3);
        assertThat(parses.get()).as(options).isEqualTo(4);
        Injections.deleteAll();
    }
}
