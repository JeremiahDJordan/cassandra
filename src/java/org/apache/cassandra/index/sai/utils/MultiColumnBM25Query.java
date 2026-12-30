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
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
 * Query words are aligned across participating columns' query analyzers through
 * {@link TextPaths#alignTerms(List)}. A document's score is the sum over query words (weighted by
 * occurrence count for repeated query words) of the best-scoring participating column for that word,
 * using {@link RankedText#idf(long, long)}, {@link RankedText#averageLength(long, long)},
 * {@link RankedText#lengthFactors(float)}, and {@link RankedText#part(float, float, float)}.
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
    private final BM25Options options;

    private MultiColumnBM25Query(List<IndexContext> contexts, float[] weights, List<Word> words, BM25Options options)
    {
        this.contexts = contexts;
        this.weights = weights;
        this.words = words;
        this.options = options;
    }

    public static MultiColumnBM25Query analyze(List<IndexContext> contexts,
                                               float[] weights,
                                               ByteBuffer queryTerm,
                                               BM25Options options)
    {
        int fieldCount = contexts.size();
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
        return new MultiColumnBM25Query(contexts, weights.clone(), Collections.unmodifiableList(new ArrayList<>(merged.values())), options);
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
        return words.size();
    }

    public Word word(int wordIndex)
    {
        return words.get(wordIndex);
    }

    public int minimumShouldMatch()
    {
        return options.minimumShouldMatch(words.size());
    }

    /**
     * Builds the {@link RankedText}-aligned prepared scoring tables from per-field document counts,
     * total token counts, and per-field term document frequencies.
     */
    public Prepared prepare(long[] docCounts, long[] totalTermCounts, Map<ByteBuffer, Long>[] fieldTermDfs)
    {
        int fieldCount = contexts.size();
        int wordCount = words.size();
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

        return new Prepared(this, wordWeights, lengthFactors, minimumShouldMatch());
    }

    /**
     * Immutable per-query scoring state backed by {@link RankedText} math.
     */
    public static final class Prepared
    {
        private final MultiColumnBM25Query query;
        private final float[][] wordWeights;
        private final float[][] lengthFactors;
        private final int minimumShouldMatch;
        private final Set<ByteBuffer>[] fieldQueryTerms;

        @SuppressWarnings("unchecked")
        private Prepared(MultiColumnBM25Query query,
                         float[][] wordWeights,
                         float[][] lengthFactors,
                         int minimumShouldMatch)
        {
            this.query = query;
            this.wordWeights = wordWeights;
            this.lengthFactors = lengthFactors;
            this.minimumShouldMatch = minimumShouldMatch;

            int fieldCount = query.fieldCount();
            this.fieldQueryTerms = new Set[fieldCount];
            for (int f = 0; f < fieldCount; f++)
            {
                Set<ByteBuffer> terms = new LinkedHashSet<>();
                for (int w = 0; w < query.wordCount(); w++)
                    terms.addAll(query.word(w).terms(f));
                this.fieldQueryTerms[f] = terms;
            }
        }

        public int minimumShouldMatch()
        {
            return minimumShouldMatch;
        }

        public int wordMultiplicity(int wordIndex)
        {
            return query.word(wordIndex).multiplicity();
        }

        public float wordWeight(int wordIndex, int fieldIndex)
        {
            return wordWeights[wordIndex][fieldIndex];
        }

        public float[] lengthFactors(int fieldIndex)
        {
            return lengthFactors[fieldIndex];
        }

        public AbstractAnalyzer[] createDocAnalyzers()
        {
            AbstractAnalyzer[] analyzers = new AbstractAnalyzer[query.fieldCount()];
            for (int f = 0; f < analyzers.length; f++)
                analyzers[f] = query.context(f).getAnalyzerFactory().create();
            return analyzers;
        }

        /**
         * Scores a reconciled live {@link Row} using the exact {@link RankedText} best-field-per-word
         * formula while applying the same {@link ByteLimitedMaterializer#exceedsMaxAnalyzedSize} and
         * {@link IndexContext#validateMaxTermSize} limits used at index time. Returns {@link Float#NaN}
         * if fewer than {@link #minimumShouldMatch()} words match.
         */
        public float scoreRow(DecoratedKey partitionKey, Row row, long nowInSec, AbstractAnalyzer[] docAnalyzers)
        {
            int fieldCount = query.fieldCount();
            int wordCount = query.wordCount();
            int[] fieldDocLengths = new int[fieldCount];
            @SuppressWarnings("unchecked")
            Map<ByteBuffer, Integer>[] fieldFreqs = new Map[fieldCount];

            boolean anyMatch = false;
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
                    fieldDocLengths[f] = indexedTokenCount;
                    fieldFreqs[f] = freqs;
                    anyMatch = true;
                }
            }

            if (!anyMatch)
                return Float.NaN;

            double sum = 0.0;
            int matchedWords = 0;
            for (int w = 0; w < wordCount; w++)
            {
                Word word = query.word(w);
                float best = Float.NaN;
                for (int f = 0; f < fieldCount; f++)
                {
                    Map<ByteBuffer, Integer> freqs = fieldFreqs[f];
                    if (freqs == null)
                        continue;
                    List<ByteBuffer> terms = word.terms(f);
                    if (terms.isEmpty())
                        continue;
                    float weight = wordWeights[w][f];
                    byte encodedLen = V10Bm25Impacts.encodeNorm(fieldDocLengths[f]);
                    float lf = lengthFactors[f][encodedLen & 0xFF];
                    for (int t = 0; t < terms.size(); t++)
                    {
                        Integer tf = freqs.get(terms.get(t));
                        if (tf != null && tf.intValue() > 0)
                        {
                            float part = RankedText.part(weight, tf.intValue(), lf);
                            if (Float.isNaN(best) || part > best)
                                best = part;
                        }
                    }
                }
                if (!Float.isNaN(best))
                {
                    matchedWords++;
                    sum += (double) best * word.multiplicity();
                }
            }

            return matchedWords >= minimumShouldMatch ? (float) sum : Float.NaN;
        }
    }
}
