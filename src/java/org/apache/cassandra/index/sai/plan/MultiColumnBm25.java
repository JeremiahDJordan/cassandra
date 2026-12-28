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

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.DocBm25Stats;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.Pair;

/**
 * Scores rows by the weighted sum of the BM25 scores of several columns, each with the terms that its own analyzer makes
 * of the query and the statistics of its own index.
 * <p>
 * The columns whose analyzers make the same terms of the query are searched together, and a row matches if enough of
 * those terms are in any of these columns. If analyzers make different terms, a row matches if it does for one of the sets
 * of terms. The score of a matching row counts all the columns.
 */
public class MultiColumnBm25
{
    /** The score of a row without enough terms. Those of the others aren't negative. */
    static final float NO_MATCH = -1;

    // The columns with a term to search
    final List<Column> columns = new ArrayList<>();
    final List<List<ByteBuffer>> termSets = new ArrayList<>();
    private final int[] minimums;

    MultiColumnBm25(List<IndexContext> contexts, RowFilter.MultiColumnBm25Expression ordering, BM25Options options)
    {
        List<Set<ByteBuffer>> distinct = new ArrayList<>();
        for (int i = 0; i < contexts.size(); i++)
        {
            Set<ByteBuffer> terms = Orderer.queryTerms(contexts.get(i), ordering.getIndexValue());
            if (terms.isEmpty())
                continue;

            int termSet = distinct.indexOf(terms);
            if (termSet < 0)
            {
                termSet = distinct.size();
                distinct.add(terms);
                termSets.add(new ArrayList<>(terms));
            }
            columns.add(new Column(contexts.get(i), ordering.weight(i), termSet));
        }

        minimums = new int[termSets.size()];
        for (int i = 0; i < minimums.length; i++)
            minimums[i] = options.minimumShouldMatch(termSets.get(i).size());
    }

    /**
     * Returns how many terms of the given set a row needs.
     */
    int minimumShouldMatch(int termSet)
    {
        return minimums[termSet];
    }

    /**
     * Returns the number of terms to search, each counted once for every column.
     */
    int searchedTerms()
    {
        int terms = 0;
        for (Column column : columns)
            terms += column.terms().size();
        return terms;
    }

    /**
     * Returns the timestamp to send the score of the given row with, that of the newest data that it is computed from.
     */
    long scoreTimestamp(Row row)
    {
        long timestamp = Long.MIN_VALUE;
        for (Column column : columns)
        {
            ColumnData data = row.getColumnData(column.context.getDefinition());
            if (data != null)
                timestamp = Math.max(timestamp, data.maxTimestamp());
        }
        return timestamp;
    }

    /**
     * Returns the score of a row after the reconciliation of its sources, or {@link #NO_MATCH}.
     */
    float score(PrimaryKey key, Row row, long nowInSec)
    {
        Document document = new Document();
        for (int i = 0; i < columns.size(); i++)
        {
            Cell<?> cell = row.getCell(columns.get(i).context.getDefinition());
            if (cell != null && cell.isLive(nowInSec))
                document.addValue(i, key, cell.buffer());
        }
        return document.score();
    }

    final class Column
    {
        final IndexContext context;
        final DocBm25Stats stats = new DocBm25Stats();
        private final float weight;
        private final int termSet;
        private final Map<ByteBuffer, Integer> ordinals = new HashMap<>();
        private AbstractAnalyzer analyzer;
        private double[] idfs;

        private Column(IndexContext context, float weight, int termSet)
        {
            this.context = context;
            this.weight = weight;
            this.termSet = termSet;
            for (ByteBuffer term : terms())
                ordinals.put(term, ordinals.size());
        }

        List<ByteBuffer> terms()
        {
            return termSets.get(termSet);
        }

        int termSet()
        {
            return termSet;
        }

        List<Pair<ByteBuffer, Expression>> termExpressions()
        {
            List<Pair<ByteBuffer, Expression>> expressions = new ArrayList<>(terms().size());
            for (ByteBuffer term : terms())
                expressions.add(Pair.create(term, new Expression(context).add(Operator.ANALYZER_MATCHES, term)));
            return expressions;
        }

        // The statistics are complete before the first score.
        private double idf(int term)
        {
            if (idfs == null)
            {
                double[] all = new double[terms().size()];
                for (int i = 0; i < all.length; i++)
                    all[i] = BM25Utils.idf(stats.getDocCount(), stats.getFrequencies().getOrDefault(terms().get(i), 0L));
                idfs = all;
            }
            return idfs[term];
        }
    }

    /**
     * The scores by column, and the terms, of a row or of the part of it in an SSTable or memtable.
     */
    final class Document
    {
        private final double[] scores = new double[columns.size()];
        private final BitSet[] matches = new BitSet[termSets.size()];

        Document()
        {
            for (int i = 0; i < matches.length; i++)
                matches[i] = new BitSet(termSets.get(i).size());
        }

        void clear()
        {
            Arrays.fill(scores, 0);
            for (BitSet terms : matches)
                terms.clear();
        }

        /**
         * Adds a value of a column, with the terms that the index makes of it.
         */
        void addValue(int index, PrimaryKey key, ByteBuffer value)
        {
            Column column = columns.get(index);
            IndexContext context = column.context;
            if (column.analyzer == null)
                column.analyzer = context.getAnalyzerFactory().create();

            int[] frequencies = new int[column.terms().size()];
            int length = 0;
            ByteBuffer indexed = context.asIndexTerm(value, context.version());
            for (ByteBuffer term : ByteLimitedMaterializer.materializeTokens(column.analyzer, indexed, context, key))
            {
                if (!context.validateMaxTermSize(key.partitionKey(), term, context.version()))
                    continue;
                length++;
                Integer ordinal = column.ordinals.get(term);
                if (ordinal != null)
                    frequencies[ordinal]++;
            }
            add(index, frequencies, length);
        }

        void add(int index, int[] frequencies, int length)
        {
            Column column = columns.get(index);
            double score = 0;
            for (int term = 0; term < frequencies.length; term++)
            {
                if (frequencies[term] == 0)
                    continue;
                score += BM25Utils.termScore(frequencies[term], length, column.stats.getAvgDocLength(), column.idf(term));
                matches[column.termSet].set(term);
            }
            scores[index] = score;
        }

        /**
         * Adds the part of the same row in another source. The live value of a column is in only one of them, so the
         * highest score of each column gives an upper bound for the row.
         */
        void merge(Document other)
        {
            for (int i = 0; i < scores.length; i++)
                scores[i] = Math.max(scores[i], other.scores[i]);
            for (int i = 0; i < matches.length; i++)
                matches[i].or(other.matches[i]);
        }

        boolean isEmpty()
        {
            for (BitSet terms : matches)
                if (!terms.isEmpty())
                    return false;
            return true;
        }

        float score()
        {
            for (int i = 0; i < matches.length; i++)
                if (matches[i].cardinality() >= minimums[i])
                    return sum();
            return NO_MATCH;
        }

        private float sum()
        {
            double sum = 0;
            for (int i = 0; i < scores.length; i++)
                sum += columns.get(i).weight * scores[i];
            return (float) sum;
        }
    }
}
