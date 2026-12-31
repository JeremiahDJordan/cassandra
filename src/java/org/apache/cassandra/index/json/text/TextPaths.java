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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.base.CharMatcher;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import io.netty.util.concurrent.FastThreadLocal;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectIdValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.TypedValue;
import org.apache.cassandra.index.json.model.PathLookup;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.sai.analyzer.JSONAnalyzerParser;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.analyzer.PhraseMatcher;
import org.apache.cassandra.utils.Hex;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;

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
        final boolean hasPositions;
        /** The paths whose values it collects, empty for one that has the text at its own place. */
        final List<String> sources;

        /**
         * @param path in the form of {@link EscapedPaths}
         * @param indexAnalyzer {@code null} for the default
         * @param queryAnalyzer {@code null} to use that of the documents
         */
        public Definition(String path, @Nullable String indexAnalyzer, @Nullable String queryAnalyzer)
        {
            this(path, indexAnalyzer, queryAnalyzer, false, Collections.emptyList());
        }

        /**
         * @param hasTyping whether it has a second field for typing. The default analyzer needs none
         * @param sources the paths whose values it collects, empty if the text is at the path itself
         */
        public Definition(String path, @Nullable String indexAnalyzer, @Nullable String queryAnalyzer, boolean hasTyping, List<String> sources)
        {
            this(path, indexAnalyzer, queryAnalyzer, hasTyping, sources, false);
        }

        private Definition(String path, @Nullable String indexAnalyzer, @Nullable String queryAnalyzer, boolean hasTyping, List<String> sources, boolean hasPositions)
        {
            this.path = path;
            this.indexAnalyzer = indexAnalyzer == null ? DEFAULT_ANALYZER : indexAnalyzer;
            this.queryAnalyzer = queryAnalyzer == null ? this.indexAnalyzer : queryAnalyzer;
            this.hasTyping = hasTyping && !this.indexAnalyzer.equals(DEFAULT_ANALYZER);
            this.hasPositions = hasPositions;
            this.sources = sources;
        }

        /**
         * @return the same path in an index that keeps the places of its words, for phrases
         */
        public Definition withPositions()
        {
            return new Definition(path, indexAnalyzer, queryAnalyzer, hasTyping, sources, true);
        }
    }

    /**
     * A place in a document whose values a path collects.
     */
    private static final class Source
    {
        private final List<String> segments;
        private final boolean isOfMembers;
        private final PathLookup lookup;

        private Source(String path)
        {
            List<String> all = EscapedPaths.split(path);
            isOfMembers = isOfMembers(all);
            segments = isOfMembers ? all.subList(0, all.size() - 1) : all;
            lookup = new PathLookup(segments);
        }

        /**
         * @return whether one of the texts passes the test, after which the others aren't looked at
         */
        private boolean hasText(JsonValue document, Predicate<String> test)
        {
            if (!isOfMembers)
                return lookup.anyMatch(document, value -> isAnyTextOf(value, test));
            return lookup.anyMatch(document, value -> anyObject(value, object -> {
                for (int i = 0; i < object.size(); i++)
                {
                    if (isAnyTextOf(object.value(i), test))
                        return true;
                }
                return false;
            }));
        }

        private static boolean isAnyTextOf(JsonValue value, Predicate<String> test)
        {
            if (value.kind() != Kind.ARRAY)
                return isTextOf(value, test);
            for (int i = 0; i < value.size(); i++)
            {
                if (isTextOf(((ArrayValue) value).element(i), test))
                    return true;
            }
            return false;
        }

        private static boolean isTextOf(JsonValue value, Predicate<String> test)
        {
            String text = text(value);
            return text != null && test.test(text);
        }

        /**
         * @return a number as it is written, a time in ISO 8601, {@code null} for what has no text
         */
        @Nullable
        private static String text(JsonValue value)
        {
            switch (value.kind())
            {
                case STRING:
                    return ((TextValue) value).text();
                case UUID:
                case INET:
                case DAY:
                case TIME:
                    return ((TypedValue) value).text();
                case OBJECT_ID:
                    return Hex.bytesToHex(((ObjectIdValue) value).bytes());
                case NUMBER:
                    return ((NumberValue) value).text();
                case BOOLEAN:
                    return Boolean.toString(((BooleanValue) value).value());
                case DATE:
                    return Instant.ofEpochMilli(((DateValue) value).millis()).toString();
                default:
                    return null;
            }
        }
    }

    /**
     * A path with one of its analyzers.
     */
    private static final class Field
    {
        private final Definition definition;
        private final List<String> segments;
        /** Whether it has the words of all members of the object at the segments, see {@link MemberWords}. */
        private final boolean isOfMembers;
        /** The members that have a path of their own. */
        private final Set<String> otherMembers = new HashSet<>();
        private final PathLookup lookup;
        /** {@code null} if the text is at the path itself. */
        @Nullable
        private final List<Source> sources;
        private final Analyzer indexAnalyzer;
        private final Analyzer queryAnalyzer;

        private Field(Definition definition)
        {
            this.definition = definition;
            List<String> all = EscapedPaths.split(definition.path);
            this.isOfMembers = isOfMembers(all);
            this.segments = isOfMembers ? all.subList(0, all.size() - 1) : all;
            this.lookup = new PathLookup(segments);
            this.sources = definition.sources.isEmpty() ? null : new ArrayList<>(definition.sources.size());
            for (String source : definition.sources)
                sources.add(new Source(source));
            this.indexAnalyzer = analyzer(definition.indexAnalyzer);
            this.queryAnalyzer = definition.queryAnalyzer.equals(definition.indexAnalyzer) ? indexAnalyzer
                                                                                           : analyzer(definition.queryAnalyzer);
        }

        /**
         * @param member of a wildcard path, {@code null} for a plain or collecting path
         * @return whether one of the texts passes the test, after which the others aren't looked at
         */
        private boolean hasText(JsonValue document, @Nullable String member, Predicate<String> test)
        {
            if (sources != null)
            {
                for (Source source : sources)
                {
                    if (source.hasText(document, test))
                        return true;
                }
                return false;
            }
            if (member == null)
                return lookup.anyMatch(document, value -> anyString(value, test));
            return lookup.anyMatch(document, value -> anyObject(value, object -> {
                JsonValue memberValue = object.get(member);
                return memberValue != null && anyString(memberValue, test);
            }));
        }
    }

    /**
     * @return whether the path stands for all members of an object
     */
    public static boolean isOfMembers(List<String> path)
    {
        return path.size() > 1 && path.get(path.size() - 1).equals("*");
    }

    private static final FastThreadLocal<Words> WORDS = new FastThreadLocal<>();

    private final List<Field> fields;
    private final boolean hasSources;
    /** By path, the place of its field for typing, or -1. */
    private final int[] typing;
    @Nullable
    private final boolean[] searched;
    private final boolean ranksPhrase;

    private TextPaths(TextPaths index, QueryExpression query)
    {
        fields = index.fields;
        hasSources = index.hasSources;
        typing = index.typing;
        searched = new boolean[fields.size()];
        ranksPhrase = query.sort() != null && query.sort().search() != null && !query.sort().search().rankedPhrases.isEmpty();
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
        else if (filter instanceof Filter.ElementMatch)
            include(((Filter.ElementMatch) filter).filter());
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
        ranksPhrase = false;
        for (Definition definition : definitions)
            fields.add(new Field(definition));
        hasSources = collectingPaths() > 0;
        typing = new int[definitions.size()];
        for (int i = 0; i < typing.length; i++)
        {
            typing[i] = definitions.get(i).hasTyping ? fields.size() : -1;
            if (typing[i] >= 0)
                fields.add(new Field(new Definition(definitions.get(i).path, DEFAULT_ANALYZER, null)));
        }
        for (Definition definition : definitions)
        {
            List<String> path = EscapedPaths.split(definition.path);
            String member = path.get(path.size() - 1);
            for (Field field : fields)
            {
                if (field.isOfMembers && !isOfMembers(path) && field.segments.equals(path.subList(0, path.size() - 1)))
                    field.otherMembers.add(member);
            }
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

    /**
     * @return whether a word can be much longer in the index than in the text
     */
    boolean hasMembers()
    {
        for (Field field : fields)
        {
            if (field.isOfMembers)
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
     * @param i the number of a path of the query
     * @return the path as a query names it, {@code null} if it looks for no word there
     */
    @Nullable
    public String path(TextQuery query, int i)
    {
        byte[] key = query.key(i);
        if (key.length == 0 && isOfMembers(query.path(i)))
            return null;
        if (key.length == 0)
            return path(query.path(i));
        List<String> segments = new ArrayList<>(fields.get(query.path(i)).segments);
        segments.add(MemberWords.member(key));
        return EscapedPaths.join(segments);
    }

    /**
     * @return whether the words at the path are those of all members of an object, see {@link MemberWords}
     */
    boolean isOfMembers(int path)
    {
        return fields.get(path).isOfMembers;
    }

    /**
     * @return where the texts of the path are in a document, each the place of a value or of an object with several
     */
    public List<List<String>> places(int path)
    {
        Field field = fields.get(path);
        if (field.sources == null)
            return Collections.singletonList(field.segments);
        List<List<String>> places = new ArrayList<>(field.sources.size());
        for (Source source : field.sources)
            places.add(source.segments);
        return places;
    }

    /**
     * @return where the texts for the phrase are
     */
    public List<List<String>> places(TextPhrase phrase)
    {
        if (phrase.member() == null || EscapedPaths.arrayPosition(phrase.member()) >= 0)
            return places(phrase.path());
        List<String> place = new ArrayList<>(fields.get(phrase.path()).segments);
        place.add(phrase.member());
        return Collections.singletonList(place);
    }

    /**
     * @return how many paths have the words of others once more
     */
    int collectingPaths()
    {
        int count = 0;
        for (Field field : fields)
            count += field.sources == null ? 0 : 1;
        return count;
    }

    /**
     * @return the place of the path, or of the one that stands for it and the other members of its object, or -1 when it is not analyzed
     */
    public int indexOf(String path)
    {
        for (int i = 0; i < typing.length; i++)
        {
            if (path(i).equals(path))
                return i;
        }
        List<String> segments = EscapedPaths.split(path);
        for (int i = 0; i < typing.length && segments.size() > 1; i++)
        {
            Field field = fields.get(i);
            if (field.isOfMembers && field.segments.equals(segments.subList(0, segments.size() - 1)))
                return i;
        }
        return -1;
    }

    /** Whether the index keeps this text as one word, just as it is written. */
    public boolean isWord(int path, String text)
    {
        int[] count = new int[1];
        analyzePlaces(fields.get(path).indexAnalyzer, text, (word, position) -> {
            if (!word.utf8ToString().equals(text))
                count[0] = -1;
            else if (count[0] >= 0)
                count[0]++;
        });
        return count[0] == 1;
    }

    public boolean sameQueryAnalyzer(int first, int second)
    {
        return fields.get(first).definition.queryAnalyzer.equals(fields.get(second).definition.queryAnalyzer);
    }

    public boolean changesLetters(int path, String pattern)
    {
        return !normalize(fields.get(path).indexAnalyzer, pattern).equals(pattern);
    }

    /** The start of a word only counts as such at the very end of the text. */
    public boolean endsInWord(int path, String text)
    {
        Analyzer analyzer = typing[path] >= 0 ? fields.get(typing[path]).indexAnalyzer : fields.get(path).queryAnalyzer;
        List<int[]> places = placesOfWords(analyzer, text);
        return !places.isEmpty() && places.get(places.size() - 1)[1] == text.length();
    }

    /**
     * @param place of the path
     * @return the member whose words the path has, or {@code null} if it has all words of the field
     */
    @Nullable
    private String member(String path, int place)
    {
        if (!fields.get(place).isOfMembers)
            return null;
        List<String> segments = EscapedPaths.split(path);
        return segments.get(segments.size() - 1);
    }

    /**
     * @return whether the words of a path are kept with their positions
     */
    public boolean havePositions()
    {
        for (Field field : fields)
        {
            if (field.definition.hasPositions)
                return true;
        }
        return false;
    }

    boolean hasPositions(int path)
    {
        return fields.get(path).definition.hasPositions;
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
            hasher.putBoolean(field.definition.hasPositions);
            hasher.putInt(field.definition.sources.size());
            for (String source : field.definition.sources)
                hasher.putInt(source.length()).putUnencodedChars(source);
        }
        return hasher.hash().asBytes();
    }

    /**
     * The text of a path is the string there, or the strings that are elements of the array there, going through arrays of objects along the path.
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
            if (field.sources != null)
                continue;
            words.start(i, field, count, field.definition.hasPositions && (searched == null || ranksPhrase));
            if (!field.isOfMembers)
                field.lookup.anyMatch(document, words.analyzeValue);
            else
                field.lookup.anyMatch(document, words.analyzeMembers);
            if (words.collector.size() == 0)
                continue;
            if (texts == null)
                texts = new TextDocument.Text[fields.size()];
            texts[i] = words.finish();
        }
        // after the others, so that the error for too many words names one of them if it is because of them
        for (int i = 0; hasSources && i < fields.size(); i++)
        {
            Field field = fields.get(i);
            if (field.sources == null || searched != null && !searched[i])
                continue;
            words.start(i, field, count, field.definition.hasPositions && (searched == null || ranksPhrase));
            for (Source source : field.sources)
                source.lookup.anyMatch(document, source.isOfMembers ? words.analyzeSourceMembers : words.analyzeSourceValue);
            if (words.collector.size() == 0)
                continue;
            if (texts == null)
                texts = new TextDocument.Text[fields.size()];
            texts[i] = words.finish();
        }
        if (words.hasLongWord)
            onLongWord.run();
        words.hasLongWord = false;
        words.start(0, null, null, false);
        if (words.collector.isSmall())
            WORDS.set(words);
        return texts == null ? null : new TextDocument(texts);
    }

    private static final class Words
    {
        private final WordCollector collector = new WordCollector();
        private int path;
        @Nullable
        private Field field;
        @Nullable
        private String name;
        @Nullable
        private KeyCount count;
        private int length;
        private boolean hasPositions;
        private int position = -1;
        private boolean hasLongWord;
        /** The key of a member with the word after it, or {@code null}. */
        @Nullable
        private BytesRef ofMember;
        private int keyLength;
        private boolean hasWordOfMember;

        private final Predicate<String> analyzeText = text -> {
            analyze(field.indexAnalyzer, text, this);
            return false;
        };

        private final Predicate<JsonValue> analyzeValue = value -> anyString(value, analyzeText);

        private final Predicate<ObjectValue> analyzeObject = members -> {
            for (int j = 0; j < members.size(); j++)
            {
                if (field.otherMembers.contains(members.name(j)))
                    continue;
                startMember(MemberWords.key(members.name(j)));
                anyString(members.value(j), analyzeText);
                endMember();
            }
            return false;
        };

        private final Predicate<JsonValue> analyzeMembers = value -> anyObject(value, analyzeObject);

        private final Predicate<JsonValue> analyzeSourceValue = value -> Source.isAnyTextOf(value, analyzeText);

        private final Predicate<ObjectValue> analyzeSourceObject = object -> {
            for (int i = 0; i < object.size(); i++)
                Source.isAnyTextOf(object.value(i), analyzeText);
            return false;
        };

        private final Predicate<JsonValue> analyzeSourceMembers = value -> anyObject(value, analyzeSourceObject);

        private void start(int path, @Nullable Field field, @Nullable KeyCount count, boolean hasPositions)
        {
            this.hasPositions = hasPositions;
            position = -1;
            this.path = path;
            this.field = field;
            this.name = field == null ? null : field.definition.path;
            this.count = count;
        }

        private void startMember(byte[] key)
        {
            ofMember = new BytesRef(Arrays.copyOf(key, key.length + 32), 0, key.length);
            keyLength = key.length;
            hasWordOfMember = false;
        }

        private void endMember()
        {
            ofMember.length = keyLength;
            if (hasWordOfMember && collector.addOnce(path, ofMember.bytes, 0, keyLength))
            {
                if (count != null)
                    count.add(name, keyLength);
                if (hasPositions)
                    collector.addPosition(position);
            }
            ofMember = null;
        }

        /**
         * No phrase goes from one string into the next.
         */
        private void startString()
        {
            if (position >= 0)
                position += PhraseMatcher.MULTI_VALUE_POSITION_GAP;
        }

        /**
         * @param word not empty, and valid during the call
         * @param isNewPlace false for one at the place of the word before it, as a synonym is
         */
        private void add(BytesRef word, boolean isNewPlace)
        {
            if ((ofMember == null ? 0 : keyLength) + word.length > MAX_WORD_BYTES)
            {
                hasLongWord = true;
                return;
            }
            if (isNewPlace)
                length++;
            if (ofMember == null)
            {
                add(word);
                return;
            }
            hasWordOfMember = true;
            ofMember.bytes = ArrayUtil.grow(ofMember.bytes, keyLength + word.length);
            System.arraycopy(word.bytes, word.offset, ofMember.bytes, keyLength, word.length);
            ofMember.length = keyLength + word.length;
            add(ofMember);
        }

        private void add(BytesRef word)
        {
            if (collector.add(path, word.bytes, word.offset, word.length) && count != null)
                count.add(name, word.length);
            if (hasPositions)
                collector.addPosition(position);
        }

        private TextDocument.Text finish()
        {
            TextDocument.Text text = collector.text(Math.max(1, length));
            collector.clear();
            length = 0;
            return text;
        }
    }

    private static boolean anyObject(JsonValue value, Predicate<ObjectValue> test)
    {
        if (value.kind() == Kind.OBJECT)
            return test.test((ObjectValue) value);
        if (value.kind() != Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if (element.kind() == Kind.OBJECT && test.test((ObjectValue) element))
                return true;
        }
        return false;
    }

    private static boolean anyString(JsonValue value, Predicate<String> test)
    {
        if (value.kind() == Kind.STRING)
            return test.test(((TextValue) value).text());
        if (value.kind() != Kind.ARRAY)
            return false;
        ArrayValue array = (ArrayValue) value;
        for (int i = 0; i < array.size(); i++)
        {
            JsonValue element = array.element(i);
            if (element.kind() == Kind.STRING && test.test(((TextValue) element).text()))
                return true;
        }
        return false;
    }

    private static void analyze(Analyzer analyzer, String text, Words words)
    {
        // all fields of an analyzer share its token stream
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            TermToBytesRefAttribute word = tokens.getAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute place = tokens.addAttribute(PositionIncrementAttribute.class);
            tokens.reset();
            boolean isFirst = true;
            words.startString();
            while (tokens.incrementToken())
            {
                words.position = Math.max(0, words.position + place.getPositionIncrement());
                BytesRef bytes = word.getBytesRef();
                if (bytes.length == 0)
                    continue;
                words.add(bytes, isFirst || place.getPositionIncrement() > 0);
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
        checkCount(weights.size());
        int[] places = new int[TextQuery.MAX_FIELDS];
        String[] members = new String[places.length];
        float[] weightOf = new float[places.length];
        int[] fieldOf = new int[places.length];
        int size = 0;
        for (Map.Entry<String, Float> entry : weights.entrySet())
        {
            int place = placeOf(entry.getKey());
            float weight = checkedWeight(entry);
            places[size] = place;
            members[size] = member(entry.getKey(), place);
            fieldOf[size] = size;
            weightOf[size++] = weight;
        }

        Map<String, Form> forms = new LinkedHashMap<>();
        Map<String, Form> formsWithTyping = new LinkedHashMap<>();
        for (int i = 0, pathCount = size; i < pathCount; i++)
        {
            Field field = fields.get(places[i]);
            int ofTyping = options.hasPrefix ? typing[places[i]] : -1;
            Form form = (ofTyping < 0 ? forms : formsWithTyping).computeIfAbsent(field.definition.queryAnalyzer, name -> new Form(field.queryAnalyzer));
            form.places |= 1L << i;
            if (ofTyping < 0)
                continue;
            // all fields for typing have the same analyzer
            form.ofTyping = fields.get(ofTyping).indexAnalyzer;
            form.placesOfTyping |= 1L << size;
            places[size] = ofTyping;
            members[size] = members[i];
            fieldOf[size] = i;
            weightOf[size++] = weightOf[i];
        }

        List<Form> allForms = new ArrayList<>(formsWithTyping.size() + forms.size());
        allForms.addAll(formsWithTyping.values());
        allForms.addAll(forms.values());
        List<List<PlacedTerms>> terms = new ArrayList<>(allForms.size());
        for (Form form : allForms)
            terms.add(form.terms(text));
        int fieldCount = weights.size();
        boolean isPerPath = options.isOfOnePath && fieldCount > 1;
        markTyped(terms, isPerPath);

        if (isPerPath)
        {
            List<TextQuery.Word> raw = new ArrayList<>();
            int[] minWordsOfField = new int[fieldCount];
            boolean needsPerField = false;
            for (int i = 0; i < allForms.size(); i++)
                needsPerField |= addFormWords(allForms.get(i), terms.get(i), options, fieldCount, minWordsOfField, raw);
            List<TextQuery.Word> all = ofMembers(raw, members);
            int totalWords = 0;
            for (TextQuery.Word word : all)
                totalWords += word.isAlternative() ? 0 : 1;
            // the parts of a word are only rounded alike for every share if each path has its own sum
            boolean isOfOnePath = options.shareOfOtherPaths == 0 ? totalWords > 1 : options.shareOfOtherPaths < 1 && totalWords > 0 || needsPerField;
            return new TextQuery(Arrays.copyOf(places, size), Arrays.copyOf(weightOf, size), Arrays.copyOf(fieldOf, size), all, false, 1, options.maxExpansions,
                                 options.isCrossFields, options.shareOfOtherPaths, isOfOnePath ? minWordsOfField : null);
        }

        List<WordInForms> words = new ArrayList<>();
        align(terms, Collections.emptyList(), true, words);
        List<TextQuery.Word> all = ofMembers(wordsOfQuery(words, options), members);
        int wordCount = 0;
        for (TextQuery.Word word : all)
            wordCount += word.isAlternative() ? 0 : 1;
        int minWords = options.minWords == null ? 1 : options.minWords.applyAsInt(wordCount);
        if (wordCount == 0 || minWords > wordCount)
            all = Collections.emptyList();
        boolean isAll = !all.isEmpty() && (options.isAll || options.minWords != null && wordCount > 1 && minWords == wordCount);
        return new TextQuery(Arrays.copyOf(places, size), Arrays.copyOf(weightOf, size), Arrays.copyOf(fieldOf, size), all, isAll, isAll || all.isEmpty() ? 1 : minWords, options.maxExpansions,
                             options.isCrossFields, fieldCount == 1 ? 0 : options.shareOfOtherPaths, null);
    }

    private static boolean addFormWords(Form form, List<PlacedTerms> formTerms, TextQuery.Options options, int fieldCount, int[] minWordsOfField, List<TextQuery.Word> out) throws InvalidTextQueryException
    {
        int count = formTerms.size();
        if (count == 0)
            return false;
        if (count > TextQuery.MAX_WORDS)
            throw tooManyWords();
        int min = options.isAll ? count : options.minWords == null ? 1 : options.minWords.applyAsInt(count);
        if (min > count)
            return false;
        // a word that the text has twice counts twice, also if only one of them is looked for in the field for typing
        long placesOfForm = form.places | form.placesOfTyping;
        for (PlacedTerms placed : formTerms)
        {
            TextQuery.Word word = TextQuery.Word.of(new ArrayList<>(placed.terms), options, placed.isTyped, placed.places);
            boolean joined = false;
            for (int i = 0; i < out.size(); i++)
            {
                if ((out.get(i).places() & placesOfForm) != 0)
                    continue;
                TextQuery.Word both = out.get(i).join(word);
                if (both != null)
                {
                    out.set(i, both);
                    joined = true;
                    break;
                }
            }
            if (!joined)
                out.add(word);
        }
        for (int f = 0; f < fieldCount; f++)
        {
            if ((form.places & (1L << f)) != 0)
                minWordsOfField[f] = min;
        }
        return min > 1;
    }

    /**
     * @param members by path of the query, {@code null} for one whose words are looked for as they are
     * @return each word in a form for each member that it is looked for in
     */
    private static List<TextQuery.Word> ofMembers(List<TextQuery.Word> words, String[] members) throws InvalidTextQueryException
    {
        Map<String, Long> places = new LinkedHashMap<>();
        for (int i = 0; i < members.length; i++)
        {
            if (members[i] != null)
                places.merge(members[i], 1L << i, (some, other) -> some | other);
        }
        if (places.isEmpty())
            return words;
        List<TextQuery.Word> all = new ArrayList<>(words.size());
        for (TextQuery.Word word : words)
        {
            int first = all.size();
            long left = word.places();
            for (Map.Entry<String, Long> member : places.entrySet())
            {
                long ofMember = word.places() & member.getValue();
                left &= ~ofMember;
                if (ofMember != 0)
                    all.add(word.ofMember(MemberWords.key(member.getKey()), ofMember));
            }
            if (left != 0)
                all.add(word.at(left));
            for (int i = first + 1; i < all.size(); i++)
                all.set(i, all.get(i).asAlternative());
        }
        return all;
    }

    /**
     * @param text of the client
     * @param slop up to {@link TextPhrase#MAX_SLOP}
     * @return {@code null} if the analyzer of the path leaves no word of the text
     */
    @Nullable
    public TextPhrase phrase(String text, String path, int slop) throws InvalidTextQueryException
    {
        int place = placeOf(path);
        if (slop < 0 || slop > TextPhrase.MAX_SLOP)
            throw new InvalidTextQueryException("The slop of a phrase must be from 0 to " + TextPhrase.MAX_SLOP);

        List<TreeSet<byte[]>> terms = new ArrayList<>();
        IntArrayList offsets = new IntArrayList();
        int[] last = { -1, 0 };
        analyzePlaces(fields.get(place).queryAnalyzer, text, (word, position) -> {
            if (word.length > MAX_WORD_BYTES)
                throw new InvalidTextQueryException("A word of a phrase has more than " + MAX_WORD_BYTES + " bytes");
            if (terms.isEmpty())
                last[1] = position;
            if (terms.isEmpty() || position != last[0])
            {
                if (terms.size() == TextQuery.MAX_WORDS)
                    throw new InvalidTextQueryException("A phrase has more than " + TextQuery.MAX_WORDS + " words");
                terms.add(new TreeSet<>(Arrays::compareUnsigned));
                offsets.addInt(position - last[1]);
                last[0] = position;
            }
            TreeSet<byte[]> ofPlace = terms.get(terms.size() - 1);
            if (ofPlace.size() == TextQuery.MAX_TERMS_OF_WORD && !ofPlace.contains(bytesOf(word)))
                throw new InvalidTextQueryException("The analyzer has more than " + TextQuery.MAX_TERMS_OF_WORD + " forms of a word of a phrase");
            ofPlace.add(bytesOf(word));
        });
        return terms.isEmpty() ? null : new TextPhrase(place, member(path, place), hasPositions(place), terms, offsets, slop, new TextQuery.Options(true, 0, 0, false, null));
    }

    public TextQuery rankedPhrase(String text, Map<String, Float> weights, int slop) throws InvalidTextQueryException
    {
        checkCount(weights.size());
        int[] paths = new int[weights.size()];
        float[] weightOf = new float[paths.length];
        int[] fields = new int[paths.length];
        List<TextQuery.Word> words = new ArrayList<>();
        List<TextPhrase> phrases = new ArrayList<>();
        int i = 0;
        for (Map.Entry<String, Float> entry : weights.entrySet())
        {
            String path = entry.getKey();
            paths[i] = placeOf(path);
            fields[i] = i;
            weightOf[i] = checkedWeight(entry);
            if (!hasPositions(paths[i]))
                throw new InvalidTextQueryException("To rank by a phrase, include " + EscapedPaths.quote(path(paths[i])) + " in phrase_paths");
            TextPhrase phrase = phrase(text, path, slop);
            if (phrase != null)
            {
                if (phrase.exact() == null)
                    throw new InvalidTextQueryException("The phrase with its slop is too wide to rank across separate values");
                phrases.add(phrase);
                for (TextQuery.Word word : phrase.words().words())
                    words.add(word.at(1L << i));
            }
            i++;
        }
        return new TextQuery(paths, weightOf, fields, words, true, 1, 0, false, 0, null, null, phrases);
    }

    /**
     * @param onWords gets the number of words of each string that was looked at
     * @return whether the document has the phrase in one of the strings at its path
     */
    public boolean hasPhrase(JsonValue document, TextPhrase phrase, IntConsumer onWords)
    {
        Field field = fields.get(phrase.path());
        return field.hasText(document, phrase.member(), text -> hasPhrase(field.indexAnalyzer, text, phrase, onWords));
    }

    private static boolean hasPhrase(Analyzer analyzer, String text, TextPhrase phrase, IntConsumer onWords)
    {
        TextPhrase.Occurrences occurrences = phrase.new Occurrences();
        onWords.accept(analyzePlaces(analyzer, text, (word, position) -> occurrences.add(ByteBuffer.wrap(word.bytes, word.offset, word.length), position)));
        return occurrences.havePhrase();
    }

    private interface PlaceVisitor<E extends Exception>
    {
        /**
         * @param word not empty, and valid during the call
         * @param position with those of the words that the analyzer leaves out, and the same for words at one place
         */
        void visit(BytesRef word, int position) throws E;
    }

    /**
     * @return the number of places, with those of the words that the analyzer leaves out
     */
    private static <E extends Exception> int analyzePlaces(Analyzer analyzer, String text, PlaceVisitor<E> visitor) throws E
    {
        int position = 0;
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            TermToBytesRefAttribute word = tokens.getAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute place = tokens.addAttribute(PositionIncrementAttribute.class);
            tokens.reset();
            while (tokens.incrementToken())
            {
                position += place.getPositionIncrement();
                BytesRef bytes = word.getBytesRef();
                if (bytes.length > 0)
                    visitor.visit(bytes, position);
            }
            tokens.end();
            return position + place.getPositionIncrement();
        }
        catch (IOException e)
        {
            // the text is in memory
            throw new AssertionError(e);
        }
    }

    /**
     * Words that are compared with those of the index as they are, without an analyzer. A document needs one of them.
     *
     * @param weights by path
     * @param options of which only those for typing errors count
     */
    public TextQuery wordsAsWritten(List<String> words, Map<String, Float> weights, TextQuery.Options options) throws InvalidTextQueryException
    {
        checkCount(weights.size());
        if (words.size() > TextQuery.MAX_WORDS)
            throw tooManyWords();
        int[] places = new int[weights.size()];
        String[] members = new String[places.length];
        float[] weightOf = new float[places.length];
        int[] fieldOf = new int[places.length];
        int size = 0;
        for (Map.Entry<String, Float> entry : weights.entrySet())
        {
            places[size] = placeOf(entry.getKey());
            members[size] = member(entry.getKey(), places[size]);
            fieldOf[size] = size;
            weightOf[size++] = checkedWeight(entry);
        }
        List<TextQuery.Word> written = new ArrayList<>(words.size());
        for (String word : words)
        {
            byte[] term = word.getBytes(StandardCharsets.UTF_8);
            if (term.length == 0 || term.length > MAX_WORD_BYTES)
                throw new InvalidTextQueryException("A word of a text search must have 1 to " + MAX_WORD_BYTES + " bytes");
            if (options.maxEdits > 0 && word.codePointCount(0, word.length()) > StringPattern.MAX_WORD_CHARACTERS)
                throw new InvalidTextQueryException("A word with typing errors must have 1 to " + StringPattern.MAX_WORD_CHARACTERS + " characters");
            written.add(TextQuery.Word.written(term, options.maxEdits, options.prefixLength, options.areEditsExact, (1L << size) - 1));
        }
        return new TextQuery(places, weightOf, fieldOf, ofMembers(written, members), false, 1, 0, false, 0, null);
    }

    private static float checkedWeight(Map.Entry<String, Float> weightOfPath) throws InvalidTextQueryException
    {
        float weight = weightOfPath.getValue();
        if (!(weight >= TextQuery.MIN_WEIGHT && weight <= TextQuery.MAX_WEIGHT))
            throw new InvalidTextQueryException("The weight of the path " + EscapedPaths.quote(weightOfPath.getKey()) + " must be from " + TextQuery.MIN_WEIGHT +
                                                " to " + TextQuery.MAX_WEIGHT);
        return weight;
    }

    /**
     * The analyzer of each path normalizes the letters of the pattern, but doesn't cut it or take its ending off.
     *
     * @param pattern of the client for one word, as of {@code LIKE}, only % for any
     * @param escape {@code null} for none
     * @param isWritten whether the letters stay as they are
     * @param names of the paths, one of which has to have a word that matches
     */
    public TextQuery wordLike(String pattern, @Nullable String escape, boolean isWritten, Collection<String> names) throws InvalidTextQueryException
    {
        boolean isAnyWord = !pattern.isEmpty() && (escape == null || escape.codePointCount(0, escape.length()) == 1 && !escape.equals("%")) && CharMatcher.is('%').matchesAllOf(pattern);
        return wordMatching(pattern, isAnyWord, names, (analyzer, before) -> StringPattern.like(pattern, escape, part -> isWritten ? part : analyzer.normalize("text", part).utf8ToString(), before));
    }

    /**
     * The analyzer of each path normalizes the letters of the word, but doesn't take its ending off.
     *
     * @param text of the client, with one word
     * @param maxEdits as of {@code TOKEN_FUZZY} in CQL
     * @param names of the paths, one of which has to have a word that matches
     */
    public TextQuery wordNear(String text, int maxEdits, Collection<String> names) throws InvalidTextQueryException
    {
        return wordMatching(text, false, names, (analyzer, before) -> StringPattern.near(Operator.TOKEN_FUZZY, normalizedWord(analyzer, text), maxEdits, before));
    }

    private static String normalizedWord(Analyzer analyzer, String text)
    {
        String word = null;
        boolean isAlone = true;
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            OffsetAttribute offsets = tokens.addAttribute(OffsetAttribute.class);
            tokens.reset();
            while (tokens.incrementToken())
            {
                isAlone = word == null;
                if (isAlone)
                    word = text.substring(offsets.startOffset(), offsets.endOffset());
            }
            tokens.end();
        }
        catch (IOException e)
        {
            // the text is in memory
            throw new AssertionError(e);
        }
        String normalized = word == null ? "" : normalize(analyzer, word);
        if (!isAlone || normalized.isEmpty())
            throw new IllegalArgumentException("The analyzer doesn't make one word of the text");
        return normalized;
    }

    private static String normalize(Analyzer analyzer, String word)
    {
        try
        {
            return LuceneAnalyzer.normalize(analyzer, word).utf8ToString();
        }
        catch (IOException e)
        {
            // the word is in memory
            throw new AssertionError(e);
        }
    }

    private interface PatternOfPath
    {
        /**
         * @param analyzer of the path
         * @param before the characters that all words of the path begin with in the index
         * @throws IllegalArgumentException if there is none, with a message for the client
         */
        StringPattern of(Analyzer analyzer, String before);
    }

    /**
     * @param written by the client
     * @param isAnyWord whether the pattern matches all words, so that none is needed
     */
    private TextQuery wordMatching(String written, boolean isAnyWord, Collection<String> names, PatternOfPath pattern) throws InvalidTextQueryException
    {
        checkCount(names.size());
        int[] places = new int[names.size()];
        float[] weights = new float[places.length];
        Arrays.fill(weights, 1);
        Map<StringPattern, TextQuery.Word> forms = new LinkedHashMap<>();
        Map<String, TextQuery.Word> anyWords = new LinkedHashMap<>();
        int i = 0;
        for (String name : names)
        {
            places[i] = placeOf(name);
            Analyzer analyzer = fields.get(places[i]).queryAnalyzer;
            String member = member(name, places[i]);
            byte[] key = member == null ? new byte[0] : MemberWords.key(member);
            String before = new String(key, StandardCharsets.UTF_8);
            long place = 1L << i++;
            if (isAnyWord)
            {
                TextQuery.Word same = anyWords.get(before);
                anyWords.put(before, same == null ? TextQuery.Word.any(written, key, place) : same.at(same.places() | place));
                continue;
            }
            MemberWords.checkIsShort(key);
            StringPattern normalized;
            try
            {
                normalized = pattern.of(analyzer, before);
            }
            catch (IllegalArgumentException e)
            {
                throw new InvalidTextQueryException(e.getMessage());
            }
            TextQuery.Word same = forms.get(normalized);
            forms.put(normalized, same == null ? TextQuery.Word.like(written, normalized, key, place) : same.at(same.places() | place));
        }
        List<TextQuery.Word> words = new ArrayList<>(forms.size());
        for (TextQuery.Word word : isAnyWord ? anyWords.values() : forms.values())
            words.add(words.isEmpty() ? word : word.asAlternative());
        return new TextQuery(places, weights, words, true, 0);
    }

    /**
     * The expression is compared with the words as the analyzer of each path leaves them.
     *
     * @param expression of the client for one whole word, as of {@code REGEX} in CQL
     * @param names of the paths, one of which has to have a word that matches
     */
    public TextQuery wordRegex(String expression, Collection<String> names) throws InvalidTextQueryException
    {
        checkCount(names.size());
        int[] places = new int[names.size()];
        float[] weights = new float[places.length];
        Arrays.fill(weights, 1);
        Map<String, TextQuery.Word> words = new LinkedHashMap<>();
        try
        {
            Automaton automaton = LikePatterns.regexAutomaton(expression);
            boolean isAnyWord = LikePatterns.acceptsAll(automaton);
            int i = 0;
            for (String name : names)
            {
                places[i] = placeOf(name);
                String member = member(name, places[i]);
                byte[] key = member == null ? new byte[0] : MemberWords.key(member);
                String before = new String(key, StandardCharsets.UTF_8);
                long place = 1L << i++;
                TextQuery.Word same = words.get(before);
                if (same != null)
                {
                    words.put(before, same.at(same.places() | place));
                    continue;
                }
                if (!isAnyWord)
                    MemberWords.checkIsShort(key);
                TextQuery.Word word = isAnyWord ? TextQuery.Word.any(expression, key, place) : TextQuery.Word.regex(expression, StringPattern.regex(expression, automaton, before), key, place);
                words.put(before, words.isEmpty() ? word : word.asAlternative());
            }
        }
        catch (TooComplexToDeterminizeException e)
        {
            throw new InvalidTextQueryException("The regular expression is too complex");
        }
        catch (IllegalArgumentException e)
        {
            throw new InvalidTextQueryException(e.getMessage());
        }
        return new TextQuery(places, weights, new ArrayList<>(words.values()), true, 0);
    }

    private static void checkCount(int paths) throws InvalidTextQueryException
    {
        if (paths == 0 || paths > TextQuery.MAX_PATHS)
            throw new InvalidTextQueryException("A text search needs 1 to " + TextQuery.MAX_PATHS + " paths, but has " + paths);
    }

    private int placeOf(String path) throws InvalidTextQueryException
    {
        int place = indexOf(path);
        if (place < 0)
            throw new InvalidTextQueryException("No index analyzes the path " + EscapedPaths.quote(path));
        return place;
    }

    /**
     * How the text of a query is cut into words for some of its paths.
     */
    private static final class Form
    {
        private final Analyzer analyzer;
        /** A bit for each path of the query. */
        private long places;
        /** {@code null} if the paths have no field for typing, or nothing is typed. */
        @Nullable
        private Analyzer ofTyping;
        private long placesOfTyping;

        private Form(Analyzer analyzer)
        {
            this.analyzer = analyzer;
        }

        /**
         * The end of the text is cut into words as the fields for typing have them.
         */
        private List<PlacedTerms> terms(String text) throws InvalidTextQueryException
        {
            List<PlacedTerms> terms = new ArrayList<>();
            int start = ofTyping == null ? text.length() : startOfTyped(ofTyping, analyzer, text);
            addTerms(analyzer, text.substring(0, start), 0, places, terms);
            if (start < text.length())
                addTerms(ofTyping, text.substring(start), start, placesOfTyping, terms);
            return terms;
        }
    }

    /** What an analyzer has at one place of the text of a query. */
    private static final class PlacedTerms
    {
        private final TreeSet<byte[]> terms = new TreeSet<>(Arrays::compareUnsigned);
        /** A bit for each path of the query that is searched for them. */
        private final long places;
        private int start;
        private int end;
        /** Whether the text can end within the word. */
        private boolean isTyped;

        private PlacedTerms(int start, int end, long places)
        {
            this.start = start;
            this.end = end;
            this.places = places;
        }
    }

    /** One word of a query in its forms, of which a document needs one. */
    private static final class WordInForms
    {
        private final List<PlacedTerms> forms;
        /** Whether each analyzer has a form of it. */
        private final boolean isInAll;

        private WordInForms(List<PlacedTerms> forms, boolean isInAll)
        {
            this.forms = forms;
            this.isInAll = isInAll;
        }
    }

    /**
     * The last word of an analyzer isn't the last one of the text if another analyzer has one after it, unless each has its own words.
     *
     * @param terms by analyzer, all that it has of the text
     */
    private static void markTyped(List<List<PlacedTerms>> terms, boolean isPerAnalyzer)
    {
        if (isPerAnalyzer)
        {
            for (List<PlacedTerms> ofAnalyzer : terms)
                markTyped(Collections.singletonList(ofAnalyzer), false);
            return;
        }
        List<PlacedTerms> last = new ArrayList<>();
        for (List<PlacedTerms> ofAnalyzer : terms)
        {
            if (!ofAnalyzer.isEmpty())
                last.add(ofAnalyzer.get(ofAnalyzer.size() - 1));
        }
        int lastStart = -1;
        for (PlacedTerms word : last)
            lastStart = Math.max(lastStart, word.start);
        for (PlacedTerms word : last)
            word.isTyped = word.end > lastStart;
    }

    /**
     * Input token position from the analyzer of one or more fields for {@link #alignTerms}.
     */
    public static final class FieldTerms
    {
        private final int start;
        private final int end;
        private final long fields;
        private final List<byte[]> terms;

        /**
         * @param fields a bit for each field with the analyzer
         */
        public FieldTerms(int start, int end, long fields, List<byte[]> terms)
        {
            this.start = start;
            this.end = end;
            this.fields = fields;
            this.terms = terms;
        }
    }

    /**
     * One distinct term form within an {@link AlignedWord} together with the bitmask of fields that produced it.
     */
    public static final class AlignedForm
    {
        private final List<byte[]> terms;
        private final long fields;
        private final long fieldsOfWordBefore;
        private final boolean isPrefix;

        private AlignedForm(List<byte[]> terms, long fields, long fieldsOfWordBefore, boolean isPrefix)
        {
            this.terms = terms;
            this.fields = fields;
            this.fieldsOfWordBefore = fieldsOfWordBefore;
            this.isPrefix = isPrefix;
        }

        public List<byte[]> terms()
        {
            return terms;
        }

        public long fields()
        {
            return fields;
        }

        /**
         * @return the fields whose analyzer has one word for this text and that of the word before
         */
        public long fieldsOfWordBefore()
        {
            return fieldsOfWordBefore;
        }

        /**
         * @return whether all words that begin with the term match
         */
        public boolean isPrefix()
        {
            return isPrefix;
        }
    }

    /**
     * One logical query word after aligning analyzer spans across fields.
     */
    public static final class AlignedWord
    {
        private final List<AlignedForm> forms;
        private final boolean isInAll;

        private AlignedWord(List<AlignedForm> forms, boolean isInAll)
        {
            this.forms = forms;
            this.isInAll = isInAll;
        }

        public List<AlignedForm> forms()
        {
            return forms;
        }

        public boolean isInAll()
        {
            return isInAll;
        }
    }

    /**
     * Aligns analyzed query terms across fields using the same overlap, trailing-word typing, and form-joining rules
     * as JSON text search.
     *
     * @param perAnalyzer the terms of each different analyzer, in the order of the text
     * @param isPerAnalyzer whether each field needs its own words, so that the last one of its analyzer is the one that is typed
     */
    public static List<AlignedWord> alignTerms(List<List<FieldTerms>> perAnalyzer,
                                               boolean hasPrefix,
                                               boolean isPerAnalyzer,
                                               boolean dropPartialStopwords)
    {
        List<List<PlacedTerms>> all = new ArrayList<>(perAnalyzer.size());
        for (int a = 0; a < perAnalyzer.size(); a++)
        {
            List<FieldTerms> src = perAnalyzer.get(a);
            List<PlacedTerms> dst = new ArrayList<>(src.size());
            for (int i = 0; i < src.size(); i++)
            {
                FieldTerms ft = src.get(i);
                PlacedTerms pt = new PlacedTerms(ft.start, ft.end, ft.fields);
                for (int t = 0; t < ft.terms.size(); t++)
                    pt.terms.add(ft.terms.get(t));
                if (!pt.terms.isEmpty())
                    dst.add(pt);
            }
            all.add(dst);
        }

        markTyped(all, isPerAnalyzer);
        List<WordInForms> raw = new ArrayList<>();
        align(all, Collections.emptyList(), true, raw);

        boolean isAnyInAll = false;
        for (int i = 0; i < raw.size(); i++)
            isAnyInAll |= raw.get(i).isInAll;

        List<AlignedWord> aligned = new ArrayList<>(raw.size());
        List<PlacedTerms> previous = Collections.emptyList();
        for (int i = 0; i < raw.size(); i++)
        {
            WordInForms wif = raw.get(i);
            if (dropPartialStopwords && isAnyInAll && !wif.isInAll)
                continue;
            List<PlacedTerms> forms = wif.forms;
            List<AlignedForm> joinedForms = new ArrayList<>(forms.size());
            for (int j = 0; j < forms.size(); j++)
            {
                PlacedTerms pt = forms.get(j);
                List<byte[]> ptTerms = new ArrayList<>(pt.terms);
                boolean isPrefix = hasPrefix && pt.isTyped && ptTerms.size() == 1;
                long ofWordBefore = previous.contains(pt) ? pt.places : 0;
                boolean merged = false;
                for (int k = 0; k < joinedForms.size() && !isPrefix; k++)
                {
                    AlignedForm existing = joinedForms.get(k);
                    if (!existing.isPrefix && sameTerms(existing.terms, ptTerms))
                    {
                        joinedForms.set(k, new AlignedForm(existing.terms, existing.fields | pt.places, existing.fieldsOfWordBefore | ofWordBefore, false));
                        merged = true;
                        break;
                    }
                }
                if (!merged)
                    joinedForms.add(new AlignedForm(Collections.unmodifiableList(ptTerms), pt.places, ofWordBefore, isPrefix));
            }
            aligned.add(new AlignedWord(Collections.unmodifiableList(joinedForms), wif.isInAll));
            previous = forms;
        }
        return aligned;
    }

    private static boolean sameTerms(List<byte[]> left, List<byte[]> right)
    {
        if (left.size() != right.size())
            return false;
        for (int i = 0; i < left.size(); i++)
        {
            if (!Arrays.equals(left.get(i), right.get(i)))
                return false;
        }
        return true;
    }

    /**
     * Words that overlap in the text are forms of each other. One that covers several words of another analyzer is a form of each of them.
     *
     * @param all by analyzer, in the order of the text
     * @param wider the forms of analyzers that have one word for all of the text here
     * @param isInAll whether no other analyzer leaves the text out
     */
    private static void align(List<List<PlacedTerms>> all, List<PlacedTerms> wider, boolean isInAll, List<WordInForms> words)
    {
        int[] next = new int[all.size()];
        while (true)
        {
            int[] ends = endsOfPart(all, next);
            if (Arrays.equals(ends, next))
                return;
            int start = Integer.MAX_VALUE;
            int end = -1;
            boolean isPartInAll = isInAll;
            for (int i = 0; i < next.length; i++)
            {
                for (PlacedTerms word : all.get(i).subList(next[i], ends[i]))
                {
                    start = Math.min(start, word.start);
                    end = Math.max(end, word.end);
                }
                isPartInAll &= ends[i] > next[i];
            }
            List<PlacedTerms> whole = new ArrayList<>(wider);
            List<List<PlacedTerms>> others = new ArrayList<>();
            for (int i = 0; i < next.length; i++)
            {
                List<PlacedTerms> ofPart = all.get(i).subList(next[i], ends[i]);
                if (ofPart.size() == 1 && ofPart.get(0).start <= start && ofPart.get(0).end >= end)
                    whole.add(ofPart.get(0));
                else if (!ofPart.isEmpty())
                    others.add(ofPart);
            }
            if (others.isEmpty())
                words.add(new WordInForms(whole, isPartInAll));
            else if (others.size() > 1 && whole.size() > wider.size())
                align(others, whole, isPartInAll, words);
            else
                addInOrder(others, whole, isPartInAll, words);
            next = ends;
        }
    }

    /**
     * Analyzers that cut the same text at different places, with no word of one inside a word of another, have forms of a word by their order.
     */
    private static void addInOrder(List<List<PlacedTerms>> others, List<PlacedTerms> whole, boolean isInAll, List<WordInForms> words)
    {
        int count = 0;
        for (List<PlacedTerms> ofAnalyzer : others)
            count = Math.max(count, ofAnalyzer.size());
        for (int i = 0; i < count; i++)
        {
            List<PlacedTerms> forms = new ArrayList<>(whole);
            for (List<PlacedTerms> ofAnalyzer : others)
                forms.add(ofAnalyzer.get(Math.min(i, ofAnalyzer.size() - 1)));
            words.add(new WordInForms(forms, isInAll));
        }
    }

    /**
     * @param next by analyzer, the first of its words that isn't aligned yet
     * @return by analyzer, the first of its words after the next part of the text, which has all words that overlap
     */
    private static int[] endsOfPart(List<List<PlacedTerms>> all, int[] next)
    {
        int[] ends = next.clone();
        int end = Integer.MAX_VALUE;
        for (int i = 0; i < next.length; i++)
        {
            if (next[i] < all.get(i).size())
                end = Math.min(end, all.get(i).get(next[i]).start + 1);
        }
        boolean hasGrown = true;
        while (hasGrown)
        {
            hasGrown = false;
            for (int i = 0; i < ends.length; i++)
            {
                for (; ends[i] < all.get(i).size() && all.get(i).get(ends[i]).start < end; ends[i]++)
                {
                    end = Math.max(end, all.get(i).get(ends[i]).end);
                    hasGrown = true;
                }
            }
        }
        return ends;
    }

    private static List<TextQuery.Word> wordsOfQuery(List<WordInForms> words, TextQuery.Options options) throws InvalidTextQueryException
    {
        boolean areCounted = options.isAll || options.minWords != null;
        boolean isAnyInAll = false;
        for (WordInForms word : words)
            isAnyInAll |= word.isInAll;
        List<TextQuery.Word> all = new ArrayList<>();
        int count = 0;
        for (WordInForms word : words)
        {
            // a stop word can be in a document where nobody knows of it, so it isn't one of all words
            if (areCounted && isAnyInAll && !word.isInAll)
                continue;
            if (++count > TextQuery.MAX_WORDS)
                throw tooManyWords();
            int first = all.size();
            for (PlacedTerms form : word.forms)
                addForm(all, first, TextQuery.Word.of(new ArrayList<>(form.terms), options, form.isTyped, form.places));
        }
        return all;
    }

    /**
     * @param first the place of the first form of the word
     */
    private static void addForm(List<TextQuery.Word> words, int first, TextQuery.Word form)
    {
        for (int i = first; i < words.size(); i++)
        {
            TextQuery.Word joined = words.get(i).join(form);
            if (joined != null)
            {
                words.set(i, joined);
                return;
            }
        }
        words.add(words.size() == first ? form : form.asAlternative());
    }

    private static InvalidTextQueryException tooManyWords()
    {
        return new InvalidTextQueryException("A text search has more than " + TextQuery.MAX_WORDS + " words");
    }

    private static byte[] bytesOf(BytesRef word)
    {
        return Arrays.copyOfRange(word.bytes, word.offset, word.offset + word.length);
    }

    /**
     * @param offset of the text in that of the query
     * @param places a bit for each path of the query that is searched for them
     */
    private static void addTerms(Analyzer analyzer, String text, int offset, long places, List<PlacedTerms> terms) throws InvalidTextQueryException
    {
        int first = terms.size();
        try (TokenStream tokens = analyzer.tokenStream("text", text))
        {
            TermToBytesRefAttribute word = tokens.getAttribute(TermToBytesRefAttribute.class);
            PositionIncrementAttribute place = tokens.addAttribute(PositionIncrementAttribute.class);
            OffsetAttribute offsets = tokens.addAttribute(OffsetAttribute.class);
            tokens.reset();
            while (tokens.incrementToken())
            {
                BytesRef bytes = word.getBytesRef();
                if (bytes.length == 0)
                    continue;
                if (bytes.length > MAX_WORD_BYTES)
                    throw new InvalidTextQueryException("A word of a text search has more than " + MAX_WORD_BYTES + " bytes");
                int start = offset + offsets.startOffset();
                int end = offset + offsets.endOffset();
                if (terms.size() == first || place.getPositionIncrement() > 0)
                {
                    if (terms.size() - first == TextQuery.MAX_WORDS)
                        throw tooManyWords();
                    terms.add(new PlacedTerms(start, end, places));
                }
                PlacedTerms last = terms.get(terms.size() - 1);
                if (last.terms.size() == TextQuery.MAX_TERMS_OF_WORD && !last.terms.contains(bytesOf(bytes)))
                    throw new InvalidTextQueryException("The analyzer has more than " + TextQuery.MAX_TERMS_OF_WORD + " forms of a word of a text search");
                last.terms.add(bytesOf(bytes));
                last.start = Math.min(last.start, start);
                last.end = Math.max(last.end, end);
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
