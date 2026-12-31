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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Analyzed multi-column BM25 query and its {@link RankedText}-aligned prepared scoring tables.
 * <p>
 * For {@link BM25Options.Type#BEST_FIELDS_PER_WORD} and {@link BM25Options.Type#CROSS_FIELDS},
 * query words are aligned across participating columns through {@link TextPaths#alignTerms(List)}.
 * For {@link BM25Options.Type#BEST_FIELDS} and {@link BM25Options.Type#MOST_FIELDS}, each column
 * evaluates its own analyzed query words against {@code operator} and {@code minimum_should_match}
 * independently and combines the matching columns' BM25 scores.
 */
public final class MultiColumnBM25Query
{
    /**
     * One distinct analyzed form of a query word and the bitmask of participating fields that produced it.
     */
    public static final class Form
    {
        private final List<ByteBuffer> terms;
        private final long fieldMask;

        private Form(List<ByteBuffer> terms, long fieldMask)
        {
            this.terms = terms;
            this.fieldMask = fieldMask;
        }

        public List<ByteBuffer> terms()
        {
            return terms;
        }

        public boolean appliesTo(int fieldIndex)
        {
            return (fieldMask & (1L << fieldIndex)) != 0L;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Form))
                return false;
            Form other = (Form) o;
            return fieldMask == other.fieldMask && terms.equals(other.terms);
        }

        @Override
        public int hashCode()
        {
            return 31 * terms.hashCode() + Long.hashCode(fieldMask);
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
        private final List<ByteBuffer> terms;
        private final int multiplicity;

        private FieldWord(List<ByteBuffer> terms, int multiplicity)
        {
            this.terms = terms;
            this.multiplicity = multiplicity;
        }

        public List<ByteBuffer> terms()
        {
            return terms;
        }

        public int multiplicity()
        {
            return multiplicity;
        }

        FieldWord withMultiplicity(int newMultiplicity)
        {
            return new FieldWord(terms, newMultiplicity);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof FieldWord))
                return false;
            return terms.equals(((FieldWord) o).terms);
        }

        @Override
        public int hashCode()
        {
            return terms.hashCode();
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
    }

    public static MultiColumnBM25Query analyze(List<IndexContext> contexts,
                                               float[] weights,
                                               ByteBuffer queryTerm,
                                               BM25Options options)
    {
        int fieldCount = contexts.size();
        BM25Options.Type type = options.type();
        if (type == BM25Options.Type.BEST_FIELDS || type == BM25Options.Type.MOST_FIELDS)
        {
            List<List<FieldWord>> perFieldWords = new ArrayList<>(fieldCount);
            int[] fieldMin = new int[fieldCount];
            for (int f = 0; f < fieldCount; f++)
            {
                List<RawPosition> raw = tokenizeField(contexts.get(f), queryTerm);
                Map<FieldWord, FieldWord> merged = new LinkedHashMap<>(raw.size() * 2);
                for (int i = 0; i < raw.size(); i++)
                {
                    RawPosition pos = raw.get(i);
                    TreeSet<byte[]> sorted = new TreeSet<>(Arrays::compareUnsigned);
                    sorted.addAll(pos.terms);
                    List<ByteBuffer> bufTerms = new ArrayList<>(sorted.size());
                    for (byte[] bytes : sorted)
                        bufTerms.add(ByteBuffer.wrap(bytes));
                    FieldWord fw = new FieldWord(Collections.unmodifiableList(bufTerms), 1);
                    FieldWord existing = merged.get(fw);
                    if (existing == null)
                        merged.put(fw, fw);
                    else
                        merged.put(existing, existing.withMultiplicity(existing.multiplicity() + 1));
                }
                List<FieldWord> list = merged.isEmpty()
                                       ? Collections.emptyList()
                                       : Collections.unmodifiableList(new ArrayList<>(merged.values()));
                perFieldWords.add(list);
                fieldMin[f] = list.isEmpty() ? Integer.MAX_VALUE : options.minimumShouldMatch(list.size());
            }
            return new MultiColumnBM25Query(contexts,
                                            weights.clone(),
                                            Collections.emptyList(),
                                            Collections.unmodifiableList(perFieldWords),
                                            fieldMin,
                                            options);
        }

        int queryCharLen = -1;
        List<List<TextPaths.FieldTerms>> perField = new ArrayList<>(fieldCount);
        for (int f = 0; f < fieldCount; f++)
        {
            List<RawPosition> raw = tokenizeField(contexts.get(f), queryTerm);
            List<TextPaths.FieldTerms> placed = new ArrayList<>(raw.size());
            int count = raw.size();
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
                placed.add(new TextPaths.FieldTerms(start, end, f, pos.terms));
            }
            perField.add(placed);
        }

        List<TextPaths.AlignedWord> aligned = TextPaths.alignTerms(perField);
        boolean anyInAll = false;
        for (int i = 0; i < aligned.size(); i++)
            anyInAll |= aligned.get(i).isInAll();

        boolean dropPartialStopwords = !options.isDisjunctive() && anyInAll;
        Map<Word, Word> merged = new LinkedHashMap<>(aligned.size() * 2);
        for (int i = 0; i < aligned.size(); i++)
        {
            TextPaths.AlignedWord aw = aligned.get(i);
            if (dropPartialStopwords && !aw.isInAll())
                continue;
            Word word = toWord(aw, fieldCount);
            Word existing = merged.get(word);
            if (existing == null)
                merged.put(word, word);
            else
                merged.put(existing, existing.withMultiplicity(existing.multiplicity() + 1));
        }
        return new MultiColumnBM25Query(contexts,
                                        weights.clone(),
                                        Collections.unmodifiableList(new ArrayList<>(merged.values())),
                                        null,
                                        null,
                                        options);
    }

    private static Word toWord(TextPaths.AlignedWord aligned, int fieldCount)
    {
        List<TextPaths.AlignedForm> srcForms = aligned.forms();
        List<Form> forms = new ArrayList<>(srcForms.size());
        List<Set<ByteBuffer>> perField = new ArrayList<>(fieldCount);
        for (int f = 0; f < fieldCount; f++)
            perField.add(new LinkedHashSet<>());

        for (int i = 0; i < srcForms.size(); i++)
        {
            TextPaths.AlignedForm af = srcForms.get(i);
            List<byte[]> rawTerms = af.terms();
            List<ByteBuffer> bufTerms = new ArrayList<>(rawTerms.size());
            for (int t = 0; t < rawTerms.size(); t++)
                bufTerms.add(ByteBuffer.wrap(rawTerms.get(t)));
            Form form = new Form(Collections.unmodifiableList(bufTerms), af.fields());
            forms.add(form);
            for (int f = 0; f < fieldCount; f++)
            {
                if (form.appliesTo(f))
                    perField.get(f).addAll(bufTerms);
            }
        }

        List<List<ByteBuffer>> fieldTerms = new ArrayList<>(fieldCount);
        for (int f = 0; f < fieldCount; f++)
        {
            Set<ByteBuffer> set = perField.get(f);
            fieldTerms.add(set.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(new ArrayList<>(set)));
        }
        return new Word(Collections.unmodifiableList(forms), Collections.unmodifiableList(fieldTerms), aligned.isInAll(), 1);
    }

    private static List<RawPosition> tokenizeField(IndexContext context, ByteBuffer queryTerm)
    {
        List<RawPosition> placed = new ArrayList<>();
        AbstractAnalyzer analyzer = context.getQueryAnalyzerFactory().create();
        analyzer.reset(queryTerm);
        try
        {
            while (analyzer.hasNext())
            {
                ByteBuffer token = analyzer.next();
                if (!token.hasRemaining())
                    continue;
                byte[] bytes = ByteBufferUtil.getArray(token);
                int posInc = analyzer.positionIncrement();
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
        return options.minimumShouldMatch(wordCount());
    }

    /**
     * @return how many words are looked for in the field, which is the same for all fields unless {@link #isPerFieldMode}
     */
    public int fieldWordCount(int fieldIndex)
    {
        return fieldWords == null ? words.size() : fieldWords.get(fieldIndex).size();
    }

    /**
     * @return the terms of the word in the field, none if the field's analyzer drops the word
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
        int count = fieldWords.get(fieldIndex).size();
        return count > 0 && fieldMinimumShouldMatch[fieldIndex] <= count;
    }

    public boolean hasAnyMatchableField()
    {
        if (fieldWords == null)
        {
            int count = words.size();
            return count > 0 && options.minimumShouldMatch(count) <= count;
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
            if (!isFieldMatchable(fieldIndex))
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
     * Builds the {@link RankedText}-aligned prepared scoring tables from per-field document counts,
     * total token counts, and per-field term document frequencies.
     */
    public Prepared prepare(long[] docCounts, long[] totalTermCounts, Map<ByteBuffer, Long>[] fieldTermDfs)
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
            float[][] fieldWordWeights = new float[fieldCount][];
            int[] fieldWordOffsets = new int[fieldCount];
            int totalFieldWords = 0;
            for (int f = 0; f < fieldCount; f++)
            {
                fieldWordOffsets[f] = totalFieldWords;
                List<FieldWord> list = fieldWords.get(f);
                int count = list.size();
                totalFieldWords += count;
                float[] wts = new float[count];
                Map<ByteBuffer, Long> dfs = fieldTermDfs[f];
                for (int w = 0; w < count; w++)
                {
                    List<ByteBuffer> terms = list.get(w).terms();
                    long bestDf = 0L;
                    for (int t = 0; t < terms.size(); t++)
                    {
                        Long df = dfs.get(terms.get(t));
                        if (df != null && df.longValue() > bestDf)
                            bestDf = df.longValue();
                    }
                    wts[w] = RankedText.wordWeight(bestDf, docCounts[f], weights[f]);
                }
                fieldWordWeights[f] = wts;
            }
            return new Prepared(this, null, fieldWordWeights, fieldWordOffsets, totalFieldWords, lengthFactors, 0);
        }

        int wordCount = words.size();
        boolean crossFields = options.isCrossFields();
        float[][] wordWeights = new float[wordCount][fieldCount];
        for (int w = 0; w < wordCount; w++)
        {
            Word word = words.get(w);
            List<Form> forms = word.forms();
            for (int fi = 0; fi < forms.size(); fi++)
            {
                Form form = forms.get(fi);
                List<ByteBuffer> formTerms = form.terms();
                long[] perFieldFormDf = new long[fieldCount];
                long crossDf = 0L;
                for (int f = 0; f < fieldCount; f++)
                {
                    if (!form.appliesTo(f))
                        continue;
                    Map<ByteBuffer, Long> dfs = fieldTermDfs[f];
                    long bestDf = 0L;
                    for (int t = 0; t < formTerms.size(); t++)
                    {
                        Long df = dfs.get(formTerms.get(t));
                        if (df != null && df.longValue() > bestDf)
                            bestDf = df.longValue();
                    }
                    perFieldFormDf[f] = bestDf;
                    if (bestDf > crossDf)
                        crossDf = bestDf;
                }
                for (int f = 0; f < fieldCount; f++)
                {
                    if (!form.appliesTo(f))
                        continue;
                    long df = crossFields ? crossDf : perFieldFormDf[f];
                    long docs = crossFields ? maxDocs : docCounts[f];
                    wordWeights[w][f] = RankedText.wordWeight(df, docs, weights[f]);
                }
            }
        }

        return new Prepared(this, wordWeights, null, null, 0, lengthFactors, options.minimumShouldMatch(wordCount));
    }

    /**
     * Immutable per-query scoring state backed by {@link RankedText} math.
     */
    public static final class Prepared
    {
        private final MultiColumnBM25Query query;
        @Nullable
        private final float[][] wordWeights;
        @Nullable
        private final float[][] fieldWordWeights;
        @Nullable
        private final int[] fieldWordOffsets;
        private final int totalFieldWords;
        private final float[][] lengthFactors;
        private final int minimumShouldMatch;
        private final Set<ByteBuffer>[] fieldQueryTerms;

        @SuppressWarnings("unchecked")
        private Prepared(MultiColumnBM25Query query,
                         @Nullable float[][] wordWeights,
                         @Nullable float[][] fieldWordWeights,
                         @Nullable int[] fieldWordOffsets,
                         int totalFieldWords,
                         float[][] lengthFactors,
                         int minimumShouldMatch)
        {
            this.query = query;
            this.wordWeights = wordWeights;
            this.fieldWordWeights = fieldWordWeights;
            this.fieldWordOffsets = fieldWordOffsets;
            this.totalFieldWords = totalFieldWords;
            this.lengthFactors = lengthFactors;
            this.minimumShouldMatch = minimumShouldMatch;

            int fieldCount = query.fieldCount();
            this.fieldQueryTerms = new Set[fieldCount];
            for (int f = 0; f < fieldCount; f++)
                this.fieldQueryTerms[f] = query.fieldTerms(f);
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
         * @return how many times the word is in the query, as analyzed for the field
         */
        public int wordMultiplicity(int wordIndex, int fieldIndex)
        {
            return query.isPerFieldMode() ? query.fieldWord(fieldIndex, wordIndex).multiplicity() : query.word(wordIndex).multiplicity();
        }

        /**
         * @return the weight of the word in the field, whose number is one of {@link #fieldWordCount}
         */
        public float wordWeight(int wordIndex, int fieldIndex)
        {
            return wordWeights == null ? fieldWordWeights[fieldIndex][wordIndex] : wordWeights[wordIndex][fieldIndex];
        }

        public boolean isFieldMatchable(int fieldIndex)
        {
            return query.isFieldMatchable(fieldIndex);
        }

        public int fieldWordCount(int fieldIndex)
        {
            return query.fieldWordCount(fieldIndex);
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

        /**
         * Scores a reconciled live {@link Row} using the active multi-column scoring type while applying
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
                Set<ByteBuffer> wanted = fieldQueryTerms[f];
                if (wanted.isEmpty())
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
                        if (wanted.contains(token))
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
                if (!dropped && freqs != null && indexedTokenCount > 0)
                {
                    if (accumulator == null)
                        accumulator = new RowAccumulator(this);
                    int wordCount = query.fieldWordCount(f);
                    for (int w = 0; w < wordCount; w++)
                    {
                        List<ByteBuffer> terms = query.terms(f, w);
                        for (int t = 0; t < terms.size(); t++)
                        {
                            Integer tf = freqs.get(terms.get(t));
                            if (tf != null)
                                accumulator.add(f, w, tf.intValue(), indexedTokenCount);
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

        public void add(int fieldIndex, int wordIndex, int tf, int docLength)
        {
            addParts(fieldIndex, wordIndex, tf, prepared.lengthFactors[fieldIndex][V10Bm25Impacts.encodeNorm(docLength) & 0xFF]);
        }

        /**
         * Adds as much as any row can get for the word in the field.
         */
        public void addUpperBound(int fieldIndex, int wordIndex)
        {
            addParts(fieldIndex, wordIndex, Integer.MAX_VALUE / 2, prepared.lengthFactors[fieldIndex][1]);
        }

        private void addParts(int fieldIndex, int wordIndex, int tf, float lengthFactor)
        {
            float weight = prepared.wordWeight(wordIndex, fieldIndex);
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
         * @return the number of distinct query words matched so far under per-word scoring modes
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
                    matchedWords++;
            }
            return matchedWords;
        }

        /**
         * @return the number of distinct query words matched so far for {@code fieldIndex} under per-field scoring modes
         */
        public int matchedFieldWordCount(int fieldIndex)
        {
            int wordCount = prepared.fieldWordCount(fieldIndex);
            int offset = prepared.fieldWordOffsets[fieldIndex];
            int matchedWords = 0;
            for (int w = 0; w < wordCount; w++)
            {
                if (bestParts[offset + w] > 0.0f)
                    matchedWords++;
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
                        matchedWords++;
                        sum += (double) part * prepared.wordMultiplicity(w, f);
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
                    matchedWords++;
                    sum += ofWord * prepared.wordMultiplicity(w, 0);
                }
            }
            return matchedWords >= prepared.minimumShouldMatch() ? (float) sum : Float.NaN;
        }
    }
}
