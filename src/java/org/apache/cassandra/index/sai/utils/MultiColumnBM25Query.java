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

package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.LuceneAnalyzer;
import org.apache.cassandra.index.sai.analyzer.NonTokenizingOptions;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;

/**
 * Analyzed BM25 query and its {@link RankedText}-aligned prepared scoring tables for multi-column
 * and fuzzy/prefix column SAI queries.
 * <p>
 * Query words are aligned across participating columns through {@link TextPaths#alignTerms}, and the columns
 * with the same form of a word share its expansions. For {@link BM25Options.Type#BEST_FIELDS} and
 * {@link BM25Options.Type#MOST_FIELDS}, each column evaluates its own analyzed query words against
 * {@code operator} and {@code minimum_should_match} independently and combines the matching columns' BM25 scores.
 */
public final class MultiColumnBM25Query
{
    public enum WordKind
    {
        EXACT,
        FUZZY,
        FUZZY_EXACT,
        PREFIX
    }

    /**
     * One distinct analyzed form of a query word and the bitmask of participating fields that produced it.
     */
    public static final class Form
    {
        private final List<ByteBuffer> terms;
        private final long fieldMask;
        private final WordKind kind;
        @Nullable
        private final StringPattern pattern;

        private Form(List<ByteBuffer> terms, long fieldMask, WordKind kind, @Nullable StringPattern pattern)
        {
            this.terms = terms;
            this.fieldMask = fieldMask;
            this.kind = kind;
            this.pattern = pattern;
        }

        private Form withFields(long newFieldMask)
        {
            return new Form(terms, newFieldMask, kind, pattern);
        }

        public List<ByteBuffer> terms()
        {
            return terms;
        }

        public long fieldMask()
        {
            return fieldMask;
        }

        public boolean appliesTo(int fieldIndex)
        {
            return (fieldMask & (1L << fieldIndex)) != 0L;
        }

        public WordKind kind()
        {
            return kind;
        }

        public boolean hasPattern()
        {
            return pattern != null;
        }

        @Nullable
        public StringPattern pattern()
        {
            return pattern;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Form))
                return false;
            Form other = (Form) o;
            return fieldMask == other.fieldMask && kind == other.kind && terms.equals(other.terms);
        }

        @Override
        public int hashCode()
        {
            int result = terms.hashCode();
            result = 31 * result + Long.hashCode(fieldMask);
            result = 31 * result + kind.hashCode();
            return result;
        }
    }

    /**
     * One logical aligned query word, holding its distinct {@link Form}s and how many times the same
     * aligned word appeared in the query.
     */
    public static final class Word
    {
        private final List<Form> forms;
        private final List<List<ByteBuffer>> fieldTerms;
        private final boolean inAllFields;
        private final int multiplicity;

        private Word(List<Form> forms, List<List<ByteBuffer>> fieldTerms, boolean inAllFields, int multiplicity)
        {
            this.forms = forms;
            this.fieldTerms = fieldTerms;
            this.inAllFields = inAllFields;
            this.multiplicity = multiplicity;
        }

        public List<Form> forms()
        {
            return forms;
        }

        public List<ByteBuffer> terms(int fieldIndex)
        {
            return fieldTerms.get(fieldIndex);
        }

        @Nullable
        public Form formForField(int fieldIndex)
        {
            for (int i = 0; i < forms.size(); i++)
            {
                Form form = forms.get(i);
                if (form.appliesTo(fieldIndex))
                    return form;
            }
            return null;
        }

        public int multiplicity()
        {
            return multiplicity;
        }

        public boolean isInAllFields()
        {
            return inAllFields;
        }

        Word withMultiplicity(int newMultiplicity)
        {
            return new Word(forms, fieldTerms, inAllFields, newMultiplicity);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Word))
                return false;
            return forms.equals(((Word) o).forms);
        }

        @Override
        public int hashCode()
        {
            return forms.hashCode();
        }
    }

    /**
     * One distinct analyzed query word for a single participating field under per-field scoring modes
     * ({@link BM25Options.Type#BEST_FIELDS} and {@link BM25Options.Type#MOST_FIELDS}).
     */
    public static final class FieldWord
    {
        private final Form form;
        private final int multiplicity;

        private FieldWord(Form form, int multiplicity)
        {
            this.form = form;
            this.multiplicity = multiplicity;
        }

        public Form form()
        {
            return form;
        }

        public List<ByteBuffer> terms()
        {
            return form.terms;
        }

        public WordKind kind()
        {
            return form.kind;
        }

        public int multiplicity()
        {
            return multiplicity;
        }

        FieldWord withMultiplicity(int newMultiplicity)
        {
            return new FieldWord(form, newMultiplicity);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof FieldWord))
                return false;
            FieldWord other = (FieldWord) o;
            return form.kind == other.form.kind && form.terms.equals(other.form.terms);
        }

        @Override
        public int hashCode()
        {
            return 31 * form.terms.hashCode() + form.kind.hashCode();
        }
    }

    /**
     * Chosen pattern expansions and truncation state for one pattern form.
     */
    public static final class PatternExpansions
    {
        public static final PatternExpansions EMPTY = new PatternExpansions(Collections.emptyList(), false);

        public final List<Expansion> chosen;
        public final boolean isCut;

        public PatternExpansions(List<Expansion> chosen, boolean isCut)
        {
            this.chosen = chosen;
            this.isCut = isCut;
        }
    }

    /**
     * One index term and its precomputed BM25 weight for a specific {@code (field, word)} slot.
     */
    public static final class WeightedTerm
    {
        public final ByteBuffer term;
        public final byte[] bytes;
        public final float weight;

        WeightedTerm(ByteBuffer term, byte[] bytes, float weight)
        {
            this.term = term;
            this.bytes = bytes;
            this.weight = weight;
        }
    }

    private static final class RawPosition
    {
        int start;
        int end;
        final boolean hasOffsets;
        final List<byte[]> terms;

        RawPosition(int start, int end, boolean hasOffsets, byte[] firstTerm)
        {
            this.start = start;
            this.end = end;
            this.hasOffsets = hasOffsets;
            this.terms = new ArrayList<>(1);
            this.terms.add(firstTerm);
        }
    }

    private final List<IndexContext> contexts;
    private final float[] weights;
    private final List<Word> words;
    @Nullable
    private final List<List<FieldWord>> fieldWords;
    @Nullable
    private final int[] fieldMinimumShouldMatch;
    private final BM25Options options;
    private final Set<Form> patternForms;
    private final long maxLists;
    private final double shareOfDefaults;

    private MultiColumnBM25Query(List<IndexContext> contexts,
                                 float[] weights,
                                 List<Word> words,
                                 @Nullable List<List<FieldWord>> fieldWords,
                                 @Nullable int[] fieldMinimumShouldMatch,
                                 BM25Options options)
    {
        this.contexts = contexts;
        this.weights = weights;
        this.words = words;
        this.fieldWords = fieldWords;
        this.fieldMinimumShouldMatch = fieldMinimumShouldMatch;
        this.options = options;

        Set<Form> patterns = new LinkedHashSet<>();
        long ofTerms = 0L;
        long ofFuzzy = 0L;
        long ofPrefixes = 0L;
        for (int f = 0; f < contexts.size(); f++)
        {
            for (int w = 0; w < fieldWordCount(f); w++)
            {
                Form form = fieldWords == null ? words.get(w).formForField(f) : fieldWords.get(f).get(w).form;
                if (form == null)
                    continue;
                int multiplicity = fieldWords == null ? words.get(w).multiplicity : fieldWords.get(f).get(w).multiplicity;
                if (form.hasPattern())
                    patterns.add(form);
                if (form.kind == WordKind.EXACT)
                    ofTerms += (long) form.terms.size() * multiplicity;
                else if (form.kind == WordKind.PREFIX)
                    ofPrefixes += multiplicity;
                else
                    ofFuzzy += multiplicity;
            }
        }
        this.patternForms = Collections.unmodifiableSet(patterns);

        boolean countsWords;
        if (fieldWords == null)
        {
            countsWords = !options.isDisjunctive() || options.minimumShouldMatch(typedWordCount(0)) > 1;
        }
        else
        {
            countsWords = !options.isDisjunctive();
            for (int f = 0; !countsWords && f < fieldMinimumShouldMatch.length; f++)
            {
                if (fieldMinimumShouldMatch[f] > 1 && fieldMinimumShouldMatch[f] < Integer.MAX_VALUE)
                    countsWords = true;
            }
        }
        float shareOfOtherPaths;
        if (contexts.size() <= 1 || options.type() == BM25Options.Type.BEST_FIELDS)
            shareOfOtherPaths = 0.0f;
        else if (options.type() == BM25Options.Type.MOST_FIELDS)
            shareOfOtherPaths = 1.0f;
        else
            shareOfOtherPaths = options.tieBreaker();
        int listsOfTerm = TextQuery.listsOfTerm(countsWords, shareOfOtherPaths, false);
        long ofPatterns = ofFuzzy * TextQuery.defaultExpansions(false) + ofPrefixes * TextQuery.defaultExpansions(true);
        this.shareOfDefaults = TextQuery.shareOfDefaults(listsOfTerm, ofTerms, ofPatterns);
        this.maxLists = listsOfTerm * (ofTerms + ofFuzzy * maxExpansions(WordKind.FUZZY) + ofPrefixes * maxExpansions(WordKind.PREFIX));
    }

    private static WordKind kindOf(List<byte[]> terms, boolean isPrefix, BM25Options options)
    {
        if (isPrefix)
            return WordKind.PREFIX;
        if (options.hasFuzziness() && terms.size() == 1 && TextQuery.canHaveEdits(new String(terms.get(0), StandardCharsets.UTF_8)))
            return options.isFuzzyAuto() ? WordKind.FUZZY : WordKind.FUZZY_EXACT;
        return WordKind.EXACT;
    }

    @Nullable
    private static StringPattern patternOf(List<byte[]> terms, WordKind kind, BM25Options options)
    {
        if (kind == WordKind.EXACT)
            return null;
        String word = new String(terms.get(0), StandardCharsets.UTF_8);
        if (kind == WordKind.PREFIX)
            return StringPattern.startingWith(word);
        return StringPattern.fuzzy(word, options.fuzzinessEdits(), options.prefixLength(), kind == WordKind.FUZZY_EXACT, true, "");
    }

    private static List<TextPaths.FieldTerms> toFieldTerms(long fields, List<RawPosition> raw, ByteBuffer queryTerm)
    {
        List<TextPaths.FieldTerms> placed = new ArrayList<>(raw.size());
        int count = raw.size();
        int queryCharLen = -1;
        for (int i = 0; i < count; i++)
        {
            RawPosition pos = raw.get(i);
            int start = pos.start;
            int end = pos.end;
            if (!pos.hasOffsets)
            {
                if (queryCharLen < 0)
                    queryCharLen = Math.max(1, UTF8Type.instance.getString(queryTerm).length());
                int span = Math.max(count, queryCharLen);
                start = (int) ((long) i * span / count);
                end = Math.max(start + 1, (int) ((long) (i + 1) * span / count));
            }
            placed.add(new TextPaths.FieldTerms(start, end, fields, pos.terms));
        }
        return placed;
    }

    /**
     * @throws InvalidRequestException if the query has too many words, or too many terms can stand for them
     */
    public static MultiColumnBM25Query analyze(List<IndexContext> contexts,
                                               float[] weights,
                                               ByteBuffer queryTerm,
                                               BM25Options options)
    {
        int fieldCount = contexts.size();
        Map<Object, Long> fieldsByAnalyzer = new LinkedHashMap<>();
        for (int f = 0; f < fieldCount; f++)
            fieldsByAnalyzer.merge(queryAnalyzerOf(contexts.get(f)), 1L << f, (some, other) -> some | other);
        List<List<TextPaths.FieldTerms>> perAnalyzer = new ArrayList<>(fieldsByAnalyzer.size());
        for (long fields : fieldsByAnalyzer.values())
        {
            IndexContext context = contexts.get(Long.numberOfTrailingZeros(fields));
            perAnalyzer.add(toFieldTerms(fields, tokenizeField(context, queryTerm), queryTerm));
        }

        boolean isPerField = options.type() == BM25Options.Type.BEST_FIELDS || options.type() == BM25Options.Type.MOST_FIELDS;
        // A minimum of 1 is the same as the operator OR.
        boolean areCounted = !options.isDisjunctive() || options.minimum() != 1;
        List<TextPaths.AlignedWord> aligned = TextPaths.alignTerms(perAnalyzer, options.isPrefix(), isPerField, areCounted && !isPerField);
        if (aligned.size() > TextQuery.MAX_WORDS)
            throw tooManyWords();

        List<Word> words = new ArrayList<>(aligned.size());
        for (int i = 0; i < aligned.size(); i++)
            words.add(toWord(aligned.get(i), fieldCount, options));

        MultiColumnBM25Query query = isPerField
                                     ? perField(contexts, weights, aligned, words, options)
                                     : new MultiColumnBM25Query(contexts, weights.clone(), distinct(words), null, null, options);
        // The defaults are lowered instead.
        if (options.maxExpansions() != null && query.maxLists > TextQuery.MAX_LISTS)
            throw new InvalidRequestException("The terms that a BM25 query searches for, times the columns, are more than " + TextQuery.MAX_LISTS +
                                              ". Use fewer words or columns, or a smaller max_expansions");
        return query;
    }

    private static InvalidRequestException tooManyWords()
    {
        return new InvalidRequestException("A BM25 query on several columns, for any or some of the words, or with fuzziness or prefix, can't have more than " + TextQuery.MAX_WORDS + " words");
    }

    private static List<Word> distinct(List<Word> words)
    {
        Map<Word, Word> merged = new LinkedHashMap<>(words.size() * 2);
        for (int i = 0; i < words.size(); i++)
            merged.merge(words.get(i), words.get(i), (existing, same) -> existing.withMultiplicity(existing.multiplicity + 1));
        return Collections.unmodifiableList(new ArrayList<>(merged.values()));
    }

    private static MultiColumnBM25Query perField(List<IndexContext> contexts,
                                                 float[] weights,
                                                 List<TextPaths.AlignedWord> aligned,
                                                 List<Word> words,
                                                 BM25Options options)
    {
        int fieldCount = contexts.size();
        // A repeated word can have the same form as another word of only some columns, in any order.
        Map<FieldWord, Long> fieldsOfForms = new HashMap<>();
        for (int w = 0; w < words.size(); w++)
        {
            List<Form> forms = words.get(w).forms;
            for (int i = 0; i < forms.size(); i++)
                fieldsOfForms.merge(new FieldWord(forms.get(i), 1), forms.get(i).fieldMask, (some, other) -> some | other);
        }
        List<List<FieldWord>> perFieldWords = new ArrayList<>(fieldCount);
        int[] fieldMin = new int[fieldCount];
        for (int f = 0; f < fieldCount; f++)
        {
            Map<FieldWord, FieldWord> merged = new LinkedHashMap<>(words.size() * 2);
            for (int w = 0; w < words.size(); w++)
            {
                List<Form> forms = words.get(w).forms;
                for (int i = 0; i < forms.size(); i++)
                {
                    // A word that covers several ones of another column counts once.
                    long isOfWordBefore = aligned.get(w).forms().get(i).fieldsOfWordBefore() >>> f & 1L;
                    if (!forms.get(i).appliesTo(f) || isOfWordBefore != 0L)
                        continue;
                    FieldWord word = new FieldWord(forms.get(i), 1);
                    // Starts of words have their own expansions for each analyzer.
                    if (word.kind() != WordKind.PREFIX)
                        word = new FieldWord(word.form.withFields(fieldsOfForms.get(word)), 1);
                    merged.merge(word, word, (existing, same) -> existing.withMultiplicity(existing.multiplicity + 1));
                }
            }
            List<FieldWord> list = Collections.unmodifiableList(new ArrayList<>(merged.values()));
            perFieldWords.add(list);
            fieldMin[f] = list.isEmpty() ? Integer.MAX_VALUE : options.minimumShouldMatch(typedWordCount(list));
        }
        return new MultiColumnBM25Query(contexts,
                                        weights.clone(),
                                        Collections.emptyList(),
                                        Collections.unmodifiableList(perFieldWords),
                                        fieldMin,
                                        options);
    }

    /**
     * @return what tells the query analyzers of two columns apart
     */
    private static Object queryAnalyzerOf(IndexContext context)
    {
        Map<String, String> options = context.getIndexMetadata().options;
        String analyzer = options.getOrDefault(LuceneAnalyzer.QUERY_ANALYZER, options.get(LuceneAnalyzer.INDEX_ANALYZER));
        if (analyzer != null)
            return analyzer;
        // Only these analyzers read the query as a value of the column.
        return Pair.create(context.getValidator(), NonTokenizingOptions.fromMap(options));
    }

    private static Word toWord(TextPaths.AlignedWord aligned, int fieldCount, BM25Options options)
    {
        List<TextPaths.AlignedForm> srcForms = aligned.forms();
        List<Form> forms = new ArrayList<>(srcForms.size());
        List<List<ByteBuffer>> fieldTerms = new ArrayList<>(Collections.nCopies(fieldCount, Collections.emptyList()));
        for (int i = 0; i < srcForms.size(); i++)
        {
            TextPaths.AlignedForm af = srcForms.get(i);
            List<byte[]> rawTerms = af.terms();
            WordKind kind = kindOf(rawTerms, af.isPrefix(), options);
            StringPattern pattern = patternOf(rawTerms, kind, options);
            List<ByteBuffer> bufTerms = new ArrayList<>(rawTerms.size());
            for (int t = 0; t < rawTerms.size(); t++)
                bufTerms.add(ByteBuffer.wrap(rawTerms.get(t)));
            Form form = new Form(Collections.unmodifiableList(bufTerms), af.fields(), kind, pattern);
            forms.add(form);
            for (int f = 0; f < fieldCount; f++)
            {
                if (form.appliesTo(f))
                    fieldTerms.set(f, form.terms);
            }
        }
        return new Word(Collections.unmodifiableList(forms), Collections.unmodifiableList(fieldTerms), aligned.isInAll(), 1);
    }

    private static List<RawPosition> tokenizeField(IndexContext context, ByteBuffer queryTerm)
    {
        List<RawPosition> placed = new ArrayList<>();
        int skippedPositions = 0;
        AbstractAnalyzer analyzer = context.getQueryAnalyzerFactory().create();
        analyzer.reset(queryTerm);
        try
        {
            while (analyzer.hasNext())
            {
                ByteBuffer token = analyzer.next();
                int posInc = analyzer.positionIncrement() + skippedPositions;
                if (!token.hasRemaining())
                {
                    skippedPositions = posInc;
                    continue;
                }
                skippedPositions = 0;
                byte[] bytes = ByteBufferUtil.getArray(token);
                int start = analyzer.startOffset();
                int end = analyzer.endOffset();
                boolean hasOffsets = start >= 0 && end >= start;
                if (!placed.isEmpty() && posInc == 0)
                {
                    RawPosition prev = placed.get(placed.size() - 1);
                    prev.terms.add(bytes);
                    if (hasOffsets && prev.hasOffsets)
                    {
                        prev.start = Math.min(prev.start, start);
                        prev.end = Math.max(prev.end, end);
                    }
                    continue;
                }
                if (placed.size() == TextQuery.MAX_WORDS)
                    throw tooManyWords();
                placed.add(new RawPosition(start, end, hasOffsets, bytes));
            }
        }
        finally
        {
            analyzer.end();
        }
        return placed;
    }

    public BM25Options.Type type()
    {
        return options.type();
    }

    public float tieBreaker()
    {
        return options.tieBreaker();
    }

    public boolean hasAnyPattern()
    {
        return !patternForms.isEmpty();
    }

    /**
     * @return each different form with a pattern, with the fields that share its expansions
     */
    public Set<Form> patternForms()
    {
        return patternForms;
    }

    public int maxExpansions(WordKind kind)
    {
        Integer explicit = options.maxExpansions();
        return TextQuery.maxExpansions(kind == WordKind.PREFIX, explicit == null ? 0 : explicit.intValue(), shareOfDefaults);
    }

    public boolean isPerFieldMode()
    {
        return fieldWords != null;
    }

    public int fieldCount()
    {
        return contexts.size();
    }

    public List<IndexContext> contexts()
    {
        return contexts;
    }

    public IndexContext context(int fieldIndex)
    {
        return contexts.get(fieldIndex);
    }

    public int wordCount()
    {
        if (fieldWords == null)
            return words.size();
        int max = 0;
        for (int f = 0; f < fieldWords.size(); f++)
            max = Math.max(max, fieldWords.get(f).size());
        return max;
    }

    public Word word(int wordIndex)
    {
        return words.get(wordIndex);
    }

    public int minimumShouldMatch()
    {
        return options.minimumShouldMatch(typedWordCount(0));
    }

    /**
     * @return how many words are looked for in the field, which is the same for all fields unless {@link #isPerFieldMode}
     */
    public int fieldWordCount(int fieldIndex)
    {
        return fieldWords == null ? words.size() : fieldWords.get(fieldIndex).size();
    }

    /**
     * @return how many times the word is in the query, as analyzed for the field
     */
    public int multiplicity(int fieldIndex, int wordIndex)
    {
        return fieldWords == null ? words.get(wordIndex).multiplicity : fieldWords.get(fieldIndex).get(wordIndex).multiplicity;
    }

    /**
     * @return the words that the minimum counts, which are those of the query as often as they were typed
     */
    public int typedWordCount(int fieldIndex)
    {
        int count = 0;
        for (int w = 0; w < fieldWordCount(fieldIndex); w++)
            count += multiplicity(fieldIndex, w);
        return count;
    }

    private static int typedWordCount(List<FieldWord> words)
    {
        int count = 0;
        for (int w = 0; w < words.size(); w++)
            count += words.get(w).multiplicity;
        return count;
    }

    /**
     * @return whether a search of one column has the rows and scores of one with the operator AND
     */
    public boolean needsAllTerms()
    {
        for (int w = 0; w < words.size(); w++)
        {
            if (words.get(w).terms(0).size() != 1 || words.get(w).multiplicity != 1)
                return false;
        }
        return minimumShouldMatch() == words.size();
    }

    /**
     * @return whether the document has enough words of a search of one column for whole words
     */
    public boolean matches(BM25Utils.DocTF document)
    {
        int matchedWords = 0;
        for (int w = 0; w < words.size(); w++)
        {
            List<ByteBuffer> terms = words.get(w).terms(0);
            for (int t = 0; t < terms.size(); t++)
            {
                if (document.getTermFrequency(terms.get(t)) > 0)
                {
                    matchedWords += words.get(w).multiplicity;
                    break;
                }
            }
        }
        return matchedWords >= minimumShouldMatch();
    }

    /**
     * @return the exact analyzed terms of the word in the field, none if the field's analyzer drops the word
     */
    public List<ByteBuffer> terms(int fieldIndex, int wordIndex)
    {
        return fieldWords == null ? words.get(wordIndex).terms(fieldIndex) : fieldWords.get(fieldIndex).get(wordIndex).terms();
    }

    public FieldWord fieldWord(int fieldIndex, int wordIndex)
    {
        return fieldWords.get(fieldIndex).get(wordIndex);
    }

    public int fieldMinimumShouldMatch(int fieldIndex)
    {
        return fieldMinimumShouldMatch[fieldIndex];
    }

    /**
     * @return {@code false} if no value of the field can match by itself under a per-field scoring mode
     */
    public boolean isFieldMatchable(int fieldIndex)
    {
        if (fieldWords == null)
            return true;
        return fieldMinimumShouldMatch[fieldIndex] <= typedWordCount(fieldIndex);
    }

    public boolean hasAnyMatchableField()
    {
        if (fieldWords == null)
        {
            return !words.isEmpty() && minimumShouldMatch() <= typedWordCount(0);
        }
        for (int f = 0; f < fieldWords.size(); f++)
        {
            if (isFieldMatchable(f))
                return true;
        }
        return false;
    }

    public boolean containsFieldTerm(int fieldIndex, ByteBuffer term)
    {
        if (fieldWords != null)
        {
            List<FieldWord> list = fieldWords.get(fieldIndex);
            for (int w = 0; w < list.size(); w++)
            {
                if (list.get(w).terms().contains(term))
                    return true;
            }
            return false;
        }
        for (int w = 0; w < words.size(); w++)
        {
            if (words.get(w).terms(fieldIndex).contains(term))
                return true;
        }
        return false;
    }

    public Set<ByteBuffer> fieldTerms(int fieldIndex)
    {
        Set<ByteBuffer> result = new LinkedHashSet<>();
        if (fieldWords != null)
        {
            // The other fields need its counts for the expansions that they share.
            if (!hasAnyPattern() && !isFieldMatchable(fieldIndex))
                return result;
            List<FieldWord> list = fieldWords.get(fieldIndex);
            for (int w = 0; w < list.size(); w++)
                result.addAll(list.get(w).terms());
            return result;
        }
        for (int w = 0; w < words.size(); w++)
            result.addAll(words.get(w).terms(fieldIndex));
        return result;
    }

    /**
     * Builds the {@link RankedText}-aligned prepared scoring tables for exact-only queries.
     */
    public Prepared prepare(long[] docCounts, long[] totalTermCounts, Map<ByteBuffer, Long>[] fieldTermDfs)
    {
        return prepare(docCounts, totalTermCounts, fieldTermDfs, Collections.emptyMap());
    }

    /**
     * Builds the {@link RankedText}-aligned prepared scoring tables from per-field document counts,
     * total token counts, per-field term document frequencies, and any collected pattern expansions.
     */
    public Prepared prepare(long[] docCounts,
                            long[] totalTermCounts,
                            Map<ByteBuffer, Long>[] fieldTermDfs,
                            Map<Form, PatternExpansions> expansions)
    {
        int fieldCount = contexts.size();
        float[] averageLengths = new float[fieldCount];
        float[][] lengthFactors = new float[fieldCount][];
        long maxDocs = 0L;

        for (int f = 0; f < fieldCount; f++)
        {
            averageLengths[f] = RankedText.averageLength(docCounts[f], totalTermCounts[f]);
            lengthFactors[f] = RankedText.lengthFactors(averageLengths[f]);
            if (docCounts[f] > maxDocs)
                maxDocs = docCounts[f];
        }

        if (fieldWords != null)
        {
            Map<Form, PreparedWordField[]> ofForms = new HashMap<>();
            PreparedWordField[][] preparedWords = new PreparedWordField[fieldCount][];
            int[] fieldWordOffsets = new int[fieldCount];
            int totalFieldWords = 0;
            for (int f = 0; f < fieldCount; f++)
            {
                List<FieldWord> list = fieldWords.get(f);
                fieldWordOffsets[f] = totalFieldWords;
                totalFieldWords += list.size();
                preparedWords[f] = new PreparedWordField[list.size()];
                for (int w = 0; w < list.size(); w++)
                {
                    Form form = list.get(w).form;
                    PreparedWordField[] ofForm = ofForms.get(form);
                    if (ofForm == null)
                    {
                        ofForm = prepareForm(form, docCounts, maxDocs, fieldTermDfs, expansions);
                        ofForms.put(form, ofForm);
                    }
                    preparedWords[f][w] = ofForm[f];
                }
            }
            return new Prepared(this, fieldWordOffsets, totalFieldWords, preparedWords, lengthFactors, 0);
        }

        int wordCount = words.size();
        PreparedWordField[][] preparedWords = new PreparedWordField[fieldCount][wordCount];
        for (int f = 0; f < fieldCount; f++)
            Arrays.fill(preparedWords[f], PreparedWordField.EMPTY);
        for (int w = 0; w < wordCount; w++)
        {
            List<Form> forms = words.get(w).forms();
            for (int i = 0; i < forms.size(); i++)
            {
                PreparedWordField[] ofForm = prepareForm(forms.get(i), docCounts, maxDocs, fieldTermDfs, expansions);
                for (int f = 0; f < fieldCount; f++)
                {
                    if (ofForm[f] != null)
                        preparedWords[f][w] = ofForm[f];
                }
            }
        }
        return new Prepared(this, null, 0, preparedWords, lengthFactors, minimumShouldMatch());
    }

    /**
     * @return by field, {@code null} for one without the form
     */
    private PreparedWordField[] prepareForm(Form form,
                                            long[] docCounts,
                                            long maxDocs,
                                            Map<ByteBuffer, Long>[] fieldTermDfs,
                                            Map<Form, PatternExpansions> expansions)
    {
        int fieldCount = contexts.size();
        PatternExpansions ofForm = expansions.getOrDefault(form, PatternExpansions.EMPTY);
        long[] exactCounts = new long[fieldCount];
        long[] mostCounts = new long[fieldCount];
        long maxExact = 0L;
        long maxMost = 0L;
        for (int f = 0; f < fieldCount; f++)
        {
            if (!form.appliesTo(f))
                continue;
            exactCounts[f] = bestDf(form.terms, fieldTermDfs[f]);
            mostCounts[f] = exactCounts[f];
            for (int e = 0; e < ofForm.chosen.size(); e++)
                mostCounts[f] = Math.max(mostCounts[f], lookupDf(fieldTermDfs[f], ofForm.chosen.get(e).word));
            maxExact = Math.max(maxExact, exactCounts[f]);
            maxMost = Math.max(maxMost, mostCounts[f]);
        }

        boolean crossFields = options.isCrossFields();
        boolean isUsual = RankedText.isUsual(maxExact, maxMost);
        PreparedWordField[] prepared = new PreparedWordField[fieldCount];
        for (int f = 0; f < fieldCount; f++)
        {
            if (!form.appliesTo(f))
                continue;
            long docs = crossFields ? maxDocs : docCounts[f];
            float exactWeight = RankedText.wordWeight(crossFields ? maxExact : exactCounts[f], docs, weights[f]);
            if (!form.hasPattern())
            {
                prepared[f] = PreparedWordField.exact(form.terms, exactWeight);
                continue;
            }
            float otherWeight = RankedText.otherWeight(crossFields ? maxMost : mostCounts[f], docs, weights[f], isUsual);
            prepared[f] = PreparedWordField.pattern(form.terms.get(0), exactWeight, otherWeight, form.pattern, ofForm);
        }
        return prepared;
    }

    private static long bestDf(List<ByteBuffer> terms, Map<ByteBuffer, Long> dfs)
    {
        long best = 0L;
        for (int t = 0; t < terms.size(); t++)
        {
            Long df = dfs.get(terms.get(t));
            if (df != null && df.longValue() > best)
                best = df.longValue();
        }
        return best;
    }

    private static long lookupDf(Map<ByteBuffer, Long> dfs, byte[] word)
    {
        Long df = dfs.get(ByteBuffer.wrap(word));
        return df == null ? 0L : df.longValue();
    }

    private static final class PreparedWordField
    {
        static final PreparedWordField EMPTY = new PreparedWordField(new WeightedTerm[0], 0.0f, null, false, null, 0, 0.0f, 0.0f);

        final WeightedTerm[] terms;
        final float maxWeight;
        @Nullable
        final StringPattern openPattern;
        final boolean isPrefix;
        @Nullable
        final byte[] exactBytes;
        final int exactCodePoints;
        final float exactWeight;
        final float otherWeight;

        private PreparedWordField(WeightedTerm[] terms,
                                  float maxWeight,
                                  @Nullable StringPattern openPattern,
                                  boolean isPrefix,
                                  @Nullable byte[] exactBytes,
                                  int exactCodePoints,
                                  float exactWeight,
                                  float otherWeight)
        {
            this.terms = terms;
            this.maxWeight = maxWeight;
            this.openPattern = openPattern;
            this.isPrefix = isPrefix;
            this.exactBytes = exactBytes;
            this.exactCodePoints = exactCodePoints;
            this.exactWeight = exactWeight;
            this.otherWeight = otherWeight;
        }

        static PreparedWordField exact(List<ByteBuffer> exactTerms, float weight)
        {
            WeightedTerm[] arr = new WeightedTerm[exactTerms.size()];
            for (int i = 0; i < exactTerms.size(); i++)
            {
                ByteBuffer buf = exactTerms.get(i);
                arr[i] = new WeightedTerm(buf, ByteBufferUtil.getArray(buf), weight);
            }
            return new PreparedWordField(arr, weight, null, false, null, 0, weight, 0.0f);
        }

        static PreparedWordField pattern(ByteBuffer exactBuf,
                                         float exactWeight,
                                         float otherWeight,
                                         StringPattern pattern,
                                         PatternExpansions expansions)
        {
            byte[] exactBytes = ByteBufferUtil.getArray(exactBuf);
            int typedCp = RankedText.characters(exactBuf);
            boolean isPrefix = pattern.isPrefix();
            List<WeightedTerm> list = new ArrayList<>(1 + expansions.chosen.size());
            list.add(new WeightedTerm(exactBuf, exactBytes, exactWeight));
            float maxWeight = exactWeight;
            for (int i = 0; i < expansions.chosen.size(); i++)
            {
                Expansion exp = expansions.chosen.get(i);
                if (Arrays.equals(exp.word, exactBytes))
                    continue;
                float weight = expandedWeight(typedCp, exp.word, exp.distance, isPrefix, otherWeight);
                list.add(new WeightedTerm(ByteBuffer.wrap(exp.word), exp.word, weight));
                if (weight > maxWeight)
                    maxWeight = weight;
            }
            if (!expansions.isCut && otherWeight > maxWeight)
                maxWeight = otherWeight;
            return new PreparedWordField(list.toArray(new WeightedTerm[0]),
                                         maxWeight,
                                         expansions.isCut ? null : pattern,
                                         isPrefix,
                                         exactBytes,
                                         typedCp,
                                         exactWeight,
                                         otherWeight);
        }

        boolean hasOpenPattern()
        {
            return openPattern != null;
        }

        /**
         * @return 0 if the term doesn't stand for the word
         */
        float weightOf(ByteBuffer term)
        {
            if (openPattern == null)
            {
                for (int t = 0; t < terms.length; t++)
                {
                    if (terms[t].term.equals(term))
                        return terms[t].weight;
                }
                return 0.0f;
            }
            byte[] bytes = ByteBufferUtil.getArray(term);
            if (!openPattern.matches(bytes))
                return 0.0f;
            if (Arrays.equals(bytes, exactBytes))
                return exactWeight;
            return expandedWeight(exactCodePoints, bytes, isPrefix ? 0 : openPattern.distance(bytes), isPrefix, otherWeight);
        }

        private static float expandedWeight(int typed, byte[] found, int distance, boolean isPrefix, float otherWeight)
        {
            return (float) (otherWeight * RankedText.near(isPrefix, typed, RankedText.characters(ByteBuffer.wrap(found)), distance));
        }
    }

    /**
     * Immutable per-query scoring state backed by {@link RankedText} math.
     */
    public static final class Prepared
    {
        private final MultiColumnBM25Query query;
        @Nullable
        private final int[] fieldWordOffsets;
        private final int totalFieldWords;
        private final PreparedWordField[][] preparedWords;
        private final float[][] lengthFactors;
        private final int minimumShouldMatch;
        private final Set<ByteBuffer>[] fieldWantedTerms;
        private final List<StringPattern>[] fieldOpenPatterns;

        @SuppressWarnings("unchecked")
        private Prepared(MultiColumnBM25Query query,
                         @Nullable int[] fieldWordOffsets,
                         int totalFieldWords,
                         PreparedWordField[][] preparedWords,
                         float[][] lengthFactors,
                         int minimumShouldMatch)
        {
            this.query = query;
            this.fieldWordOffsets = fieldWordOffsets;
            this.totalFieldWords = totalFieldWords;
            this.preparedWords = preparedWords;
            this.lengthFactors = lengthFactors;
            this.minimumShouldMatch = minimumShouldMatch;

            int fieldCount = query.fieldCount();
            this.fieldWantedTerms = new Set[fieldCount];
            this.fieldOpenPatterns = new List[fieldCount];
            for (int f = 0; f < fieldCount; f++)
            {
                Set<ByteBuffer> wanted = new HashSet<>();
                List<StringPattern> open = null;
                PreparedWordField[] ofField = preparedWords[f];
                for (int w = 0; w < ofField.length; w++)
                {
                    PreparedWordField pw = ofField[w];
                    for (int t = 0; t < pw.terms.length; t++)
                        wanted.add(pw.terms[t].term);
                    if (pw.hasOpenPattern())
                    {
                        if (open == null)
                            open = new ArrayList<>(2);
                        open.add(pw.openPattern);
                    }
                }
                this.fieldWantedTerms[f] = wanted;
                this.fieldOpenPatterns[f] = open == null ? Collections.emptyList() : open;
            }
        }

        public BM25Options.Type type()
        {
            return query.type();
        }

        public float tieBreaker()
        {
            return query.tieBreaker();
        }

        public boolean isPerFieldMode()
        {
            return query.isPerFieldMode();
        }

        public int fieldCount()
        {
            return query.fieldCount();
        }

        public int minimumShouldMatch()
        {
            return minimumShouldMatch;
        }

        /**
         * @return whether the search has fuzziness or prefix
         */
        public boolean hasPatternOptions()
        {
            return query.options.hasPatternOptions();
        }

        /**
         * @return how many times the word is in the query, as analyzed for the field
         */
        public int wordMultiplicity(int wordIndex, int fieldIndex)
        {
            return query.multiplicity(fieldIndex, wordIndex);
        }

        /**
         * @return the maximum weight across all exact and expanded terms of the word in the field
         */
        public float maxWordWeight(int wordIndex, int fieldIndex)
        {
            return preparedWords[fieldIndex][wordIndex].maxWeight;
        }

        /**
         * @return the exact and chosen expanded terms with their precomputed BM25 weights for {@code (fieldIndex, wordIndex)}
         */
        public WeightedTerm[] wordTerms(int fieldIndex, int wordIndex)
        {
            return preparedWords[fieldIndex][wordIndex].terms;
        }

        public boolean isFieldMatchable(int fieldIndex)
        {
            return query.isFieldMatchable(fieldIndex);
        }

        public int fieldWordCount(int fieldIndex)
        {
            return query.fieldWordCount(fieldIndex);
        }

        public int typedWordCount(int fieldIndex)
        {
            return query.typedWordCount(fieldIndex);
        }

        /**
         * @return how few different words of the field can be {@code minimum} words of the query
         */
        public int fewestWords(int fieldIndex, int minimum)
        {
            int[] multiplicities = new int[query.fieldWordCount(fieldIndex)];
            for (int w = 0; w < multiplicities.length; w++)
                multiplicities[w] = query.multiplicity(fieldIndex, w);
            Arrays.sort(multiplicities);
            int fewest = 0;
            for (int left = minimum; left > 0 && fewest < multiplicities.length; fewest++)
                left -= multiplicities[multiplicities.length - 1 - fewest];
            return fewest;
        }

        public int fieldMinimumShouldMatch(int fieldIndex)
        {
            return query.fieldMinimumShouldMatch(fieldIndex);
        }

        public float[] lengthFactors(int fieldIndex)
        {
            return lengthFactors[fieldIndex];
        }

        public float partForPerField(float weight, int tf, float lengthFactor)
        {
            return query.type() == BM25Options.Type.MOST_FIELDS
                   ? RankedText.partWithShare(weight, tf, lengthFactor)
                   : RankedText.part(weight, tf, lengthFactor);
        }

        /**
         * @return whether the other fields of a word add a share of their own parts to that of the best one
         */
        public boolean hasShare()
        {
            return query.tieBreaker() > 0.0f;
        }

        /**
         * With a {@code tie_breaker} of 1 all fields count in full, but {@link RankedText} still adds the smallest part
         * for the best field of each word if it counts the matched words.
         *
         * @return whether the best field of a word adds a part of its own
         */
        public boolean hasBestPart()
        {
            return query.tieBreaker() < 1.0f || !query.options.isDisjunctive() || minimumShouldMatch > 1;
        }

        /**
         * Combines the scores of the first {@code count} fields, or upper bounds of them, under {@code best_fields} or
         * {@code most_fields}. The result never falls when one of them rises.
         *
         * @param fieldScores 0 for a field that doesn't match
         * @return 0 if no field matches
         */
        public double combineFieldScores(double[] fieldScores, int count)
        {
            int best = 0;
            double sum = 0.0;
            for (int i = 0; i < count; i++)
            {
                sum += fieldScores[i];
                if (fieldScores[i] > fieldScores[best])
                    best = i;
            }
            if (count == 0 || query.type() == BM25Options.Type.MOST_FIELDS)
                return sum;

            double others = 0.0;
            for (int i = 0; i < count; i++)
            {
                if (i != best)
                    others += fieldScores[i];
            }
            return fieldScores[best] + (double) query.tieBreaker() * others;
        }

        public AbstractAnalyzer[] createDocAnalyzers()
        {
            AbstractAnalyzer[] analyzers = new AbstractAnalyzer[query.fieldCount()];
            for (int f = 0; f < analyzers.length; f++)
                analyzers[f] = query.context(f).getAnalyzerFactory().create();
            return analyzers;
        }

        private static boolean matchesAny(List<StringPattern> patterns, ByteBuffer token)
        {
            if (patterns.isEmpty())
                return false;
            byte[] bytes = ByteBufferUtil.getArray(token);
            for (int i = 0; i < patterns.size(); i++)
            {
                if (patterns.get(i).matches(bytes))
                    return true;
            }
            return false;
        }

        /**
         * Scores a reconciled live {@link Row} using the active scoring mode while applying
         * the same {@link ByteLimitedMaterializer#exceedsMaxAnalyzedSize} and
         * {@link IndexContext#validateMaxTermSize} limits used at index time. Returns {@link Float#NaN}
         * if the row does not satisfy the query's matching rules.
         */
        public float scoreRow(DecoratedKey partitionKey, Row row, long nowInSec, AbstractAnalyzer[] docAnalyzers)
        {
            int fieldCount = query.fieldCount();
            RowAccumulator accumulator = null;
            for (int f = 0; f < fieldCount; f++)
            {
                Set<ByteBuffer> wanted = fieldWantedTerms[f];
                List<StringPattern> openPatterns = fieldOpenPatterns[f];
                if (wanted.isEmpty() && openPatterns.isEmpty())
                    continue;
                IndexContext ctx = query.context(f);
                ColumnMetadata col = ctx.getDefinition();
                Cell<?> cell = row.getCell(col);
                if (cell == null || !cell.isLive(nowInSec))
                    continue;

                AbstractAnalyzer analyzer = docAnalyzers[f];
                Version version = ctx.version();
                long maxAnalyzedSize = IndexContext.maxAnalyzedSize(version);
                boolean usesLiteralPrefix = ctx.usesLiteralPrefix(version);
                int literalPrefixBytes = usesLiteralPrefix ? IndexContext.literalPrefixBytes() : 0;
                int rawTokenCount = 0;
                long bytesCount = 0L;
                int indexedTokenCount = 0;
                boolean dropped = false;
                Map<ByteBuffer, Integer> freqs = null;
                // The index has the start of a long value as its only term, which is what the start of a word matches there.
                ByteBuffer truncatedToken = null;
                analyzer.reset(cell.buffer());
                try
                {
                    while (analyzer.hasNext())
                    {
                        ByteBuffer token = analyzer.next();
                        rawTokenCount++;
                        bytesCount += token.remaining();
                        if (ByteLimitedMaterializer.exceedsMaxAnalyzedSize(rawTokenCount, bytesCount, maxAnalyzedSize))
                        {
                            dropped = true;
                            break;
                        }
                        ByteBuffer checkedToken = usesLiteralPrefix && token.remaining() > literalPrefixBytes
                                                  ? IndexContext.truncateUtf8Prefix(token, literalPrefixBytes)
                                                  : token;
                        if (!ctx.validateMaxTermSize(partitionKey, checkedToken, version))
                            continue;
                        indexedTokenCount++;
                        if (checkedToken != token)
                            truncatedToken = ByteBufferUtil.clone(checkedToken);
                        if (wanted.contains(token) || matchesAny(openPatterns, token))
                        {
                            if (freqs == null)
                                freqs = new HashMap<>();
                            ByteBuffer key = ByteBufferUtil.clone(token);
                            Integer prev = freqs.get(key);
                            freqs.put(key, prev == null ? Integer.valueOf(1) : Integer.valueOf(prev.intValue() + 1));
                        }
                    }
                }
                finally
                {
                    analyzer.end();
                }
                if (!dropped && (freqs != null || truncatedToken != null))
                {
                    if (accumulator == null)
                        accumulator = new RowAccumulator(this);
                    PreparedWordField[] ofField = preparedWords[f];
                    for (int w = 0; w < ofField.length; w++)
                    {
                        PreparedWordField pw = ofField[w];
                        // Only the whole value tells whether it begins with more than the index has of it.
                        if (truncatedToken != null && pw.isPrefix && pw.exactBytes.length <= literalPrefixBytes)
                        {
                            float weight = pw.weightOf(truncatedToken);
                            if (weight > 0.0f)
                                accumulator.add(f, w, weight, 1, indexedTokenCount);
                            continue;
                        }
                        if (freqs == null)
                            continue;
                        if (pw.hasOpenPattern())
                        {
                            for (Map.Entry<ByteBuffer, Integer> entry : freqs.entrySet())
                            {
                                float weight = pw.weightOf(entry.getKey());
                                if (weight > 0.0f)
                                    accumulator.add(f, w, weight, entry.getValue().intValue(), indexedTokenCount);
                            }
                        }
                        else
                        {
                            for (int t = 0; t < pw.terms.length; t++)
                            {
                                WeightedTerm wt = pw.terms[t];
                                Integer tf = freqs.get(wt.term);
                                if (tf != null)
                                    accumulator.add(f, w, wt.weight, tf.intValue(), indexedTokenCount);
                            }
                        }
                    }
                }
            }

            return accumulator == null ? Float.NaN : accumulator.score();
        }
    }

    /**
     * Collects the terms found in one row and scores it, or an upper bound of it if they come from several sources.
     */
    public static final class RowAccumulator
    {
        private final Prepared prepared;
        // By word, or by field and word under per-field scoring modes. Every part is above 0, so 0 is a word that wasn't found.
        private final float[] bestParts;
        // By word and field
        @Nullable
        private final float[] shareParts;

        public RowAccumulator(Prepared prepared)
        {
            this.prepared = prepared;
            if (prepared.isPerFieldMode())
            {
                this.bestParts = new float[prepared.totalFieldWords];
                this.shareParts = null;
            }
            else
            {
                int wordCount = prepared.query.wordCount();
                this.bestParts = new float[wordCount];
                this.shareParts = prepared.hasShare() ? new float[wordCount * prepared.fieldCount()] : null;
            }
        }

        public void add(int fieldIndex, int wordIndex, float weight, int tf, int docLength)
        {
            addParts(fieldIndex, wordIndex, weight, tf, prepared.lengthFactors[fieldIndex][V10Bm25Impacts.encodeNorm(docLength) & 0xFF]);
        }

        /**
         * Adds as much as any row can get for the word in the field.
         */
        public void addUpperBound(int fieldIndex, int wordIndex)
        {
            addParts(fieldIndex, wordIndex, prepared.maxWordWeight(wordIndex, fieldIndex), Integer.MAX_VALUE / 2, prepared.lengthFactors[fieldIndex][1]);
        }

        private void addParts(int fieldIndex, int wordIndex, float weight, int tf, float lengthFactor)
        {
            if (prepared.isPerFieldMode())
            {
                addTo(bestParts, prepared.fieldWordOffsets[fieldIndex] + wordIndex, prepared.partForPerField(weight, tf, lengthFactor));
                return;
            }
            if (shareParts == null)
            {
                addTo(bestParts, wordIndex, RankedText.part(weight, tf, lengthFactor));
                return;
            }
            float tieBreaker = prepared.tieBreaker();
            if (prepared.hasBestPart())
                addTo(bestParts, wordIndex, RankedText.partWithShare(weight * (1.0f - tieBreaker), tf, lengthFactor));
            addTo(shareParts, wordIndex * prepared.fieldCount() + fieldIndex, RankedText.partWithShare(weight * tieBreaker, tf, lengthFactor));
        }

        private static void addTo(float[] parts, int i, float part)
        {
            if (part > parts[i])
                parts[i] = part;
        }

        /**
         * @return the words matched so far under per-word scoring modes, as often as they are in the query
         */
        public int matchedWordCount()
        {
            int fieldCount = prepared.fieldCount();
            int matchedWords = 0;
            for (int w = 0; w < bestParts.length; w++)
            {
                boolean matched = bestParts[w] > 0.0f;
                if (!matched && shareParts != null)
                {
                    int base = w * fieldCount;
                    for (int f = 0; f < fieldCount; f++)
                    {
                        if (shareParts[base + f] > 0.0f)
                        {
                            matched = true;
                            break;
                        }
                    }
                }
                if (matched)
                    matchedWords += prepared.wordMultiplicity(w, 0);
            }
            return matchedWords;
        }

        /**
         * @return the words matched so far for {@code fieldIndex} under per-field scoring modes, as often as they are in the query
         */
        public int matchedFieldWordCount(int fieldIndex)
        {
            int wordCount = prepared.fieldWordCount(fieldIndex);
            int offset = prepared.fieldWordOffsets[fieldIndex];
            int matchedWords = 0;
            for (int w = 0; w < wordCount; w++)
            {
                if (bestParts[offset + w] > 0.0f)
                    matchedWords += prepared.wordMultiplicity(w, fieldIndex);
            }
            return matchedWords;
        }

        /**
         * @return whether any field before {@code fieldLimit} already reached its {@code minimum_should_match}
         */
        public boolean hasMatchedFieldBefore(int fieldLimit)
        {
            for (int f = 0; f < fieldLimit; f++)
            {
                if (prepared.isFieldMatchable(f) && matchedFieldWordCount(f) >= prepared.fieldMinimumShouldMatch(f))
                    return true;
            }
            return false;
        }

        /**
         * @return {@link Float#NaN} if the row doesn't satisfy the query's matching rules
         */
        public float score()
        {
            return prepared.isPerFieldMode() ? scorePerField() : scorePerWord();
        }

        private float scorePerField()
        {
            double[] fieldScores = new double[prepared.fieldCount()];
            for (int f = 0; f < fieldScores.length; f++)
            {
                int wordCount = prepared.fieldWordCount(f);
                int matchedWords = 0;
                double sum = 0.0;
                for (int w = 0; w < wordCount; w++)
                {
                    float part = bestParts[prepared.fieldWordOffsets[f] + w];
                    if (part > 0.0f)
                    {
                        int multiplicity = prepared.wordMultiplicity(w, f);
                        matchedWords += multiplicity;
                        sum += (double) part * multiplicity;
                    }
                }
                if (matchedWords >= prepared.fieldMinimumShouldMatch(f))
                    fieldScores[f] = sum;
            }
            double score = prepared.combineFieldScores(fieldScores, fieldScores.length);
            return score > 0.0 ? (float) score : Float.NaN;
        }

        private float scorePerWord()
        {
            int fieldCount = prepared.fieldCount();
            int matchedWords = 0;
            double sum = 0.0;
            for (int w = 0; w < bestParts.length; w++)
            {
                double ofWord = bestParts[w];
                for (int f = 0; shareParts != null && f < fieldCount; f++)
                    ofWord += shareParts[w * fieldCount + f];
                if (ofWord > 0.0)
                {
                    int multiplicity = prepared.wordMultiplicity(w, 0);
                    matchedWords += multiplicity;
                    sum += ofWord * multiplicity;
                }
            }
            return matchedWords >= prepared.minimumShouldMatch() ? (float) sum : Float.NaN;
        }
    }
}
