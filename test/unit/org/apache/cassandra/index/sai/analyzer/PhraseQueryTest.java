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

package org.apache.cassandra.index.sai.analyzer;

import java.io.IOException;
import java.util.BitSet;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PhraseQueryTest extends SAITester
{
    private static final String STOP_WORDS = "{\"tokenizer\":{\"name\":\"whitespace\"}," +
                                             "\"filters\":[{\"name\":\"stop\",\"args\":{\"words\":\"of\"}}]}";
    // c is indexed and searched as c and d at one position
    private static final String SYNONYMS = "{\"tokenizer\":{\"name\":\"whitespace\"}," +
                                           "\"filters\":[{\"name\":\"synonym\",\"args\":{\"synonyms\":\"c => c\\\\,d\"}}]}";

    private StorageCompatibilityMode savedMode;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testMatchesLucene() throws Exception
    {
        assertMatchesLucene("{\"tokenizer\":{\"name\":\"whitespace\"}}", "a", "b");
        assertMatchesLucene(STOP_WORDS, "a", "b", "c", "of");
        assertMatchesLucene(SYNONYMS, "a", "b", "c", "d");
    }

    private void assertMatchesLucene(String options, String... words) throws Exception
    {
        IndexContext context = createIndexContext(options);
        Random random = new Random(41);
        // Lucene finds the repeated terms of a phrase by their first positions in the first document with all terms, so
        // that document has each term at a position of its own
        String[] documents = new String[400];
        documents[0] = "a b d c";
        for (int i = 1; i < documents.length; i++)
            documents[i] = randomText(random, words, 1 + random.nextInt(12));

        try (Analyzer analyzer = JSONAnalyzerParser.parse(options).left;
             ByteBuffersDirectory directory = new ByteBuffersDirectory())
        {
            try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer)))
            {
                for (String text : documents)
                {
                    Document document = new Document();
                    document.add(new TextField("body", text, Field.Store.NO));
                    writer.addDocument(document);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(directory))
            {
                IndexSearcher searcher = new IndexSearcher(reader);
                for (int i = 0; i < 300; i++)
                {
                    String phrase = randomText(random, words, 1 + random.nextInt(5));
                    for (int slop = 0; slop <= 6; slop++)
                    {
                        BitSet expected = new BitSet();
                        for (ScoreDoc hit : searcher.search(lucenePhrase(analyzer, phrase, slop), documents.length).scoreDocs)
                            expected.set(hit.doc);
                        PhraseQuery query = phrase(context, phrase, slop);
                        for (int j = 0; j < documents.length; j++)
                            assertEquals('"' + phrase + "\"~" + slop + " on " + documents[j], expected.get(j), matches(query, documents[j]));
                    }
                }
            }
        }
    }

    private static String randomText(Random random, String[] words, int length)
    {
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < length; i++)
            text.append(words[random.nextInt(words.length)]).append(' ');
        return text.toString();
    }

    private static org.apache.lucene.search.PhraseQuery lucenePhrase(Analyzer analyzer, String phrase, int slop) throws IOException
    {
        org.apache.lucene.search.PhraseQuery.Builder builder = new org.apache.lucene.search.PhraseQuery.Builder().setSlop(slop);
        try (TokenStream tokens = analyzer.tokenStream("body", phrase))
        {
            CharTermAttribute term = tokens.addAttribute(CharTermAttribute.class);
            PositionIncrementAttribute increment = tokens.addAttribute(PositionIncrementAttribute.class);
            tokens.reset();
            int position = -1;
            while (tokens.incrementToken())
            {
                position += increment.getPositionIncrement();
                builder.add(new Term("body", term.toString()), position);
            }
            tokens.end();
        }
        return builder.build();
    }

    /**
     * Tokens that repeat a term at one offset need a single occurrence, with and without slop.
     */
    @Test
    public void testRepeatedTermAtOneOffset()
    {
        IndexContext context = createIndexContext("{\"tokenizer\":{\"name\":\"whitespace\"}," +
                                                  "\"filters\":[{\"name\":\"keywordrepeat\"},{\"name\":\"porterstem\"}]}");
        for (int slop = 0; slop <= 3; slop++)
        {
            PhraseQuery query = phrase(context, "run run", slop);
            assertTrue(matches(query, "run run"));
            assertTrue(matches(query, "running running"));
            assertFalse(matches(query, "run"));
            assertFalse(matches(query, "running"));

            PhraseQuery reordered = phrase(context, "run red run", slop);
            assertEquals(slop >= 2, matches(reordered, "red running running"));
            assertFalse(matches(reordered, "red running"));
        }
    }

    @Test(timeout = 30_000)
    public void testManyRepeatedTerms()
    {
        IndexContext context = createIndexContext(STOP_WORDS);
        int repetitions = 180;
        StringBuilder phrase = new StringBuilder("a");
        String gap = " of".repeat(repetitions - 2) + " a";
        for (int i = 1; i < repetitions; i++)
            phrase.append(gap);
        phrase.append(" of of").append(gap);

        int[] positions = new int[8_000];
        for (int i = 0; i < positions.length; i++)
            positions[i] = i * repetitions;

        assertFalse(phrase(context, phrase.toString(), repetitions - 2).matches(new int[][]{ positions }));
        assertTrue(phrase(context, phrase.toString(), repetitions - 1).matches(new int[][]{ positions }));
    }

    @Test
    public void testLargePositions()
    {
        IndexContext context = createIndexContext(STOP_WORDS);
        PhraseQuery query = phrase(context, "a b", 65535);
        int max = Integer.MAX_VALUE;
        assertFalse(query.matches(new int[][]{ { 0 }, { max } }));
        assertFalse(query.matches(new int[][]{ { max }, { 0 } }));
        assertTrue(query.matches(new int[][]{ { 0, max - 65536 }, { max } }));
        assertFalse(query.matches(new int[][]{ { 0, max - 65537 }, { max } }));
        assertTrue(query.matches(new int[][]{ { max }, { 0, max - 65534 } }));
        assertFalse(query.matches(new int[][]{ { max }, { 0, max - 65535 } }));
        assertFalse(phrase(context, "a a", 65535).matches(new int[][]{ { max } }));
    }

    private IndexContext createIndexContext(String analyzer)
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, body text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' " +
                                   "WITH OPTIONS = {'index_analyzer': '" + analyzer + "', 'positions': 'true'}");
        return getIndexContext(index);
    }

    private static PhraseQuery phrase(IndexContext context, String phrase, int slop)
    {
        return new PhraseQuery(context, UTF8Type.instance.decompose('"' + phrase + "\"~" + slop));
    }

    private static boolean matches(PhraseQuery query, String text)
    {
        return query.matches(UTF8Type.instance.decompose(text));
    }
}
