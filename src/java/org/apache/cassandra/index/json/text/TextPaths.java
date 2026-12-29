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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.sai.analyzer.JSONAnalyzerParser;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.util.BytesRef;

/**
 * The analyzed paths of an index, in their order. Safe to share between threads, as an analyzer keeps what a text needs by
 * thread.
 * <p>
 * A path can have a second field for typing, which comes after all paths. Its words are only cut and in lower case, so that
 * they have what somebody has typed so far. An analyzer like {@code english} keeps "running" as "run", which "runn" isn't
 * the start of.
 */
public final class TextPaths implements AutoCloseable
{
    public static final String DEFAULT_ANALYZER = "standard";

    /** Of a word. */
    static final int MAX_WORD_BYTES = 1024;

    /**
     * An analyzed path as the options of the index have it. The analyzers have the form of the options of SAI:
     * the name of one that is built in, or the JSON of a custom one.
     */
    public static final class Definition
    {
        final String path;
        final String indexAnalyzer;
        final String queryAnalyzer;
        final boolean hasTyping;

        /**
         * @param path in the form of {@link EscapedPaths}
         * @param indexAnalyzer {@code null} for the default
         * @param queryAnalyzer {@code null} to use that of the documents
         */
        public Definition(String path, @Nullable String indexAnalyzer, @Nullable String queryAnalyzer)
        {
            this(path, indexAnalyzer, queryAnalyzer, false);
        }

        /**
         * @param hasTyping whether it has a second field for typing. The default analyzer needs none
         */
        public Definition(String path, @Nullable String indexAnalyzer, @Nullable String queryAnalyzer, boolean hasTyping)
        {
            this.path = path;
            this.indexAnalyzer = indexAnalyzer == null ? DEFAULT_ANALYZER : indexAnalyzer;
            this.queryAnalyzer = queryAnalyzer == null ? this.indexAnalyzer : queryAnalyzer;
            this.hasTyping = hasTyping && !this.indexAnalyzer.equals(DEFAULT_ANALYZER);
        }
    }

    /**
     * A path with one of its analyzers.
     */
    private static final class Field
    {
        private final Definition definition;
        private final PathLookup lookup;
        private final Analyzer indexAnalyzer;
        private final Analyzer queryAnalyzer;

        private Field(Definition definition)
        {
            this.definition = definition;
            this.lookup = new PathLookup(EscapedPaths.split(definition.path));
            this.indexAnalyzer = analyzer(definition.indexAnalyzer);
            this.queryAnalyzer = definition.queryAnalyzer.equals(definition.indexAnalyzer) ? indexAnalyzer
                                                                                           : analyzer(definition.queryAnalyzer);
        }
    }

    private static final FastThreadLocal<Words> WORDS = new FastThreadLocal<>();
    /** A thread keeps the arrays for so many words, about those of 30 KB of text. */
    private static final int MAX_KEPT_WORDS = 4096;

    private final List<Field> fields;
    /** By path, the place of its field for typing, or -1. */
    private final int[] typing;
    @Nullable
    private final boolean[] searched;

    private TextPaths(TextPaths index, QueryExpression query)
    {
        fields = index.fields;
        typing = index.typing;
        searched = new boolean[fields.size()];
        include(query.filter());
        if (query.sort() != null && query.sort().search() != null)
            include(query.sort().search());
    }

    /** Shares the analyzers of this index, keeping path numbers unchanged. */
    public TextPaths forQuery(QueryExpression query)
    {
        return fields.isEmpty() ? this : new TextPaths(this, query);
    }

    private void include(Filter filter)
    {
        if (filter instanceof Filter.TextMatch)
            include(((Filter.TextMatch) filter).query());
        else if (filter instanceof Filter.Group)
        {
            for (Filter member : ((Filter.Group) filter).members())
                include(member);
        }
    }

    private void include(TextQuery query)
    {
        for (int i = 0; i < query.pathCount(); i++)
            searched[query.path(i)] = true;
    }

    /**
     * @throws InvalidRequestException if an analyzer is not valid
     */
    public TextPaths(List<Definition> definitions)
    {
        this.fields = new ArrayList<>();
        this.searched = null;
        for (Definition definition : definitions)
            fields.add(new Field(definition));
        typing = new int[definitions.size()];
        for (int i = 0; i < typing.length; i++)
        {
            typing[i] = definitions.get(i).hasTyping ? fields.size() : -1;
            if (typing[i] >= 0)
                fields.add(new Field(new Definition(definitions.get(i).path, DEFAULT_ANALYZER, null)));
        }
    }

    private static Analyzer analyzer(String option)
    {
        try
        {
            return JSONAnalyzerParser.parse(option).left;
        }
        catch (IOException e)
        {
            throw new InvalidRequestException("Invalid analyzer " + option + ": " + e.getMessage(), e);
        }
    }

    /**
     * @return whether an analyzer of the documents isn't one that is built in
     */
    boolean hasCustomAnalyzer()
    {
        for (Field field : fields)
        {
            if (field.definition.indexAnalyzer.contains("{"))
                return true;
        }
        return false;
    }

    boolean hasTyping()
    {
        return fields.size() > typing.length;
    }

    /**
     * @return the number of paths, with the fields for typing
     */
    public int size()
    {
        return fields.size();
    }

    public String path(int path)
    {
        return fields.get(path).definition.path;
    }

    /**
     * @return the place of the path, or -1 when it is not analyzed
     */
    public int indexOf(String path)
    {
        for (int i = 0; i < typing.length; i++)
        {
            if (path(i).equals(path))
                return i;
        }
        return -1;
    }

    /**
     * @return what decides which words a segment has. The analyzer of the queries doesn't
     */
    public byte[] hash()
    {
        Hasher hasher = Hashing.sha256().newHasher().putInt(fields.size());
        for (Field field : fields)
        {
            for (String part : new String[]{ field.definition.path, field.definition.indexAnalyzer })
                hasher.putInt(part.length()).putUnencodedChars(part);
        }
        return hasher.hash().asBytes();
    }

    /**
     * The text of a path is the string there, or the strings that are elements of the array there.
     *
     * @return {@code null} when no path has a word
     */
    @Nullable
    public TextDocument document(JsonValue document)
    {
        return document(document, () -> {}, null);
    }

    /**
     * @param onLongWord called for a document with a word that has too many bytes for the index
     * @param count gets each different word of a path, {@code null} for a document that has to be indexed whatever it has
     */
    @Nullable
    public TextDocument document(JsonValue document, Runnable onLongWord, @Nullable KeyCount count)
    {
        Words words = WORDS.get();
        if (words == null)
            words = new Words();
        else
            WORDS.set(null);

        TextDocument.Text[] texts = null;
        for (int i = 0; i < fields.size(); i++)
        {
            if (searched != null && !searched[i])
                continue;
            Field field = fields.get(i);
            JsonValue value = field.lookup.find(document);
            if (value == null)
                continue;
            words.start(i, path(i), count);
            if (value.kind() == Kind.STRING)
                analyze(field.indexAnalyzer, ((TextValue) value).text(), words);
            else if (value.kind() == Kind.ARRAY)
            {
                for (int j = 0; j < value.size(); j++)
                {
                    JsonValue element = ((ArrayValue) value).element(j);
                    if (element.kind() == Kind.STRING)
                        analyze(field.indexAnalyzer, ((TextValue) element).text(), words);
                }
            }
            if (words.size == 0)
                continue;
            if (texts == null)
                texts = new TextDocument.Text[fields.size()];
            texts[i] = words.finish();
        }
        if (words.hasLongWord)
            onLongWord.run();
        words.hasLongWord = false;
        words.start(0, null, null);
        if (words.words.length <= MAX_KEPT_WORDS)
            WORDS.set(words);
        return texts == null ? null : new TextDocument(texts);
    }

    private static final class Words implements WordVisitor<RuntimeException>
    {
        private byte[][] words = new byte[32][];
        private int[] hashes = new int[32];
        private int[] frequencies = new int[32];
        /** 1 more than the place of a word, by its hash, or 0. At most half of the places are used. */
        private int[] table = new int[64];
        private int path;
        private String name;
        @Nullable
        private KeyCount count;
        private int size;
        private int length;
        private boolean hasLongWord;

        private void start(int path, @Nullable String name, @Nullable KeyCount count)
        {
            this.path = path;
            this.name = name;
            this.count = count;
        }

        @Override
        public void visit(BytesRef word, boolean isNewPlace)
        {
            if (word.length > MAX_WORD_BYTES)
            {
                hasLongWord = true;
                return;
            }
            if (isNewPlace)
                length++;
            int hash = MemoryText.hash(path, word.bytes, word.offset, word.length);
            int place = place(hash);
            while (table[place] != 0 && !(hashes[table[place] - 1] == hash && isAt(table[place] - 1, word)))
                place = place + 1 & table.length - 1;
            if (table[place] != 0)
            {
                frequencies[table[place] - 1]++;
                return;
            }
            if (count != null)
                count.add(name, word.length);
            if (size == words.length)
            {
                grow();
                place = place(hash);
                while (table[place] != 0)
                    place = place + 1 & table.length - 1;
            }
            words[size] = Arrays.copyOfRange(word.bytes, word.offset, word.offset + word.length);
            hashes[size] = hash;
            frequencies[size] = 1;
            table[place] = ++size;
        }

        private int place(int hash)
        {
            return hash & table.length - 1;
        }

        private boolean isAt(int i, BytesRef word)
        {
            return Arrays.equals(words[i], 0, words[i].length, word.bytes, word.offset, word.offset + word.length);
        }

        private void grow()
        {
            words = Arrays.copyOf(words, 2 * size);
            hashes = Arrays.copyOf(hashes, 2 * size);
            frequencies = Arrays.copyOf(frequencies, 2 * size);
            table = new int[4 * size];
            for (int i = 0; i < size; i++)
            {
                int place = place(hashes[i]);
                while (table[place] != 0)
                    place = place + 1 & table.length - 1;
                table[place] = i + 1;
            }
        }

        private TextDocument.Text finish()
        {
            TextDocument.Text text = new TextDocument.Text(Arrays.copyOf(words, size), Arrays.copyOf(hashes, size), Arrays.copyOf(frequencies, size), Math.max(1, length));
            for (int i = 0; i < size; i++)
            {
                // most texts have far fewer words than the table has places
                int place = place(hashes[i]);
                while (table[place] != i + 1)
                    place = place + 1 & table.length - 1;
                table[place] = 0;
                words[i] = null;
            }
            size = length = 0;
            return text;
        }
    }

    private interface WordVisitor<E extends Exception>
    {
        /**
         * @param word not empty, and valid during the call
         * @param isNewPlace false for one at the place of the word before it, as a synonym is
         */
        void visit(BytesRef word, boolean isNewPlace) throws E;
    }

    private static <E extends Exception> void analyze(Analyzer analyzer, String text, WordVisitor<E> visitor) throws E
    {
        // all fields of an analyzer share its token stream
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            TermToBytesRefAttribute word = tokens.getAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute place = tokens.addAttribute(PositionIncrementAttribute.class);
            tokens.reset();
            boolean isFirst = true;
            while (tokens.incrementToken())
            {
                BytesRef bytes = word.getBytesRef();
                if (bytes.length == 0)
                    continue;
                visitor.visit(bytes, isFirst || place.getPositionIncrement() > 0);
                isFirst = false;
            }
            tokens.end();
        }
        catch (IOException e)
        {
            // the text is in memory
            throw new AssertionError(e);
        }
    }

    /**
     * @param text of the client
     * @param weights by path
     */
    public TextQuery query(String text, Map<String, Float> weights, TextQuery.Options options) throws InvalidTextQueryException
    {
        if (weights.isEmpty() || weights.size() > TextQuery.MAX_PATHS)
            throw new InvalidTextQueryException("A text search needs 1 to " + TextQuery.MAX_PATHS + " paths, but has " +
                                                weights.size());

        int[] places = new int[TextQuery.MAX_FIELDS];
        float[] weightOf = new float[places.length];
        int size = 0;
        for (Map.Entry<String, Float> entry : weights.entrySet())
        {
            String quoted = EscapedPaths.quote(entry.getKey());
            int place = indexOf(entry.getKey());
            if (place < 0)
                throw new InvalidTextQueryException("No index analyzes the path " + quoted);
            float weight = entry.getValue();
            if (!(weight >= TextQuery.MIN_WEIGHT && weight <= TextQuery.MAX_WEIGHT))
                throw new InvalidTextQueryException("The weight of the path " + quoted + " must be from " + TextQuery.MIN_WEIGHT +
                                                    " to " + TextQuery.MAX_WEIGHT);
            if (size > 0 && !queryAnalyzer(place).equals(queryAnalyzer(places[0])))
                throw new InvalidTextQueryException("The paths " + EscapedPaths.quote(path(places[0])) + " and " + quoted +
                                                    " have different query analyzers");
            places[size] = place;
            weightOf[size++] = weight;
        }

        long paths = places(0, size);
        long untyped = 0;
        for (int i = 0, all = size; options.hasPrefix && i < all; i++)
        {
            if (typing[places[i]] < 0)
            {
                untyped |= places(i, i + 1);
                continue;
            }
            places[size] = typing[places[i]];
            weightOf[size++] = weightOf[i];
        }
        long typed = places(0, size) & ~paths;

        Analyzer analyzer = fields.get(places[0]).queryAnalyzer;
        List<TextQuery.Word> words = new ArrayList<>();
        Analyzer ofTyping = fields.get(places[size - 1]).indexAnalyzer;
        int start = typed == 0 ? text.length() : startOfTyped(ofTyping, analyzer, text);
        if (start == text.length())
        {
            addWords(words(analyzer, text), options, true, null, paths, false, words);
        }
        else
        {
            // the end of the text is cut into words as the fields for typing have them, and at other paths as their analyzer does
            String end = text.substring(start);
            addWords(words(analyzer, text.substring(0, start)), options, false, null, paths, false, words);
            List<byte[]> before = words.isEmpty() ? null : words.get(words.size() - 1).terms();
            List<TextQuery.Word> typedWords = new ArrayList<>();
            addWords(words(ofTyping, end), options, true, before, typed, false, typedWords);
            List<TextQuery.Word> others = new ArrayList<>();
            if (untyped != 0)
                addWords(words(analyzer, end), options, true, before, untyped, !typedWords.isEmpty(), others);

            int count = Math.max(typedWords.size(), others.size());
            // a stop word or a single letter can be in a document where nobody knows of it, so it isn't one of all words
            boolean isUnknown = typedWords.isEmpty() || untyped != 0 && others.isEmpty();
            if (isUnknown && options.isAll && !words.isEmpty())
                count = 0;
            if (words.size() + count > TextQuery.MAX_WORDS)
                throw tooManyWords();
            for (int i = 0; i < count; i++)
            {
                if (!typedWords.isEmpty())
                    words.add(typedWords.get(Math.min(i, typedWords.size() - 1)));
                if (!others.isEmpty())
                    words.add(others.get(Math.min(i, others.size() - 1)));
            }
        }
        return new TextQuery(Arrays.copyOf(places, size), Arrays.copyOf(weightOf, size), words, options.isAll, options.maxExpansions);
    }

    /**
     * @return a bit for each path of a query from the first one to before the end
     */
    private static long places(int first, int end)
    {
        return (1L << end) - (1L << first);
    }

    private static InvalidTextQueryException tooManyWords()
    {
        return new InvalidTextQueryException("A text search has more than " + TextQuery.MAX_WORDS + " words");
    }

    private static List<List<byte[]>> words(Analyzer analyzer, String text) throws InvalidTextQueryException
    {
        List<List<byte[]>> words = new ArrayList<>();
        analyze(analyzer, text, (word, isNewPlace) -> {
            if (word.length > MAX_WORD_BYTES)
                throw new InvalidTextQueryException("A word of a text search has more than " + MAX_WORD_BYTES + " bytes");
            if (isNewPlace)
            {
                if (words.size() == TextQuery.MAX_WORDS)
                    throw tooManyWords();
                words.add(new ArrayList<>(1));
            }
            words.get(words.size() - 1).add(BytesRef.deepCopyOf(word).bytes);
        });
        return words;
    }

    /**
     * @param hasLast whether the last one of them is the last word of the query
     * @param before the terms of the word before them, or {@code null}
     */
    private static void addWords(List<List<byte[]>> words, TextQuery.Options options, boolean hasLast, @Nullable List<byte[]> before, long places, boolean isAlternative,
                                 List<TextQuery.Word> all)
    {
        for (int i = 0; i < words.size(); i++)
        {
            TextQuery.Word word = TextQuery.Word.of(words.get(i), options, hasLast && i == words.size() - 1, i == 0 ? before : words.get(i - 1), places, isAlternative);
            if (word != null)
                all.add(word);
        }
    }

    /**
     * The last word of a text is typed, and so is all of the word that the analyzer of the paths has there, as "foo-bar" can
     * be one word of a path and two of its field for typing.
     *
     * @return the length of the text if a field for typing has no word of it
     */
    private static int startOfTyped(Analyzer ofTyping, Analyzer ofPaths, String text)
    {
        List<int[]> typed = placesOfWords(ofTyping, text);
        int start = typed.isEmpty() ? text.length() : typed.get(typed.size() - 1)[0];
        List<int[]> places = placesOfWords(ofPaths, text);
        for (int i = places.size() - 1; i >= 0; i--)
        {
            if (places.get(i)[0] < start && places.get(i)[1] > start)
                start = places.get(i)[0];
        }
        return start;
    }

    /**
     * @return the start and the end of each word in the text
     */
    private static List<int[]> placesOfWords(Analyzer analyzer, String text)
    {
        List<int[]> places = new ArrayList<>();
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            OffsetAttribute offset = tokens.addAttribute(OffsetAttribute.class);
            tokens.reset();
            while (tokens.incrementToken())
                places.add(new int[]{ offset.startOffset(), offset.endOffset() });
            tokens.end();
        }
        catch (IOException e)
        {
            // the text is in memory
            throw new AssertionError(e);
        }
        return places;
    }

    private String queryAnalyzer(int path)
    {
        return fields.get(path).definition.queryAnalyzer;
    }

    /**
     * For paths that only check some options. Those of an index are not closed, as searches and compactions that still run
     * when it is dropped would fail. What their analyzers keep goes with them.
     */
    @Override
    public void close()
    {
        if (searched != null)
            return;
        for (Field field : fields)
        {
            field.indexAnalyzer.close();
            field.queryAnalyzer.close();
        }
    }
}
