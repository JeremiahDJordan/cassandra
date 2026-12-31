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

import java.util.List;

import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * A {@link PrimaryKeyWithScore} produced by multi-column weighted BM25 scoring.
 * <p>
 * Unlike single-column BM25, a matching row may have null cells in some participating columns while
 * matching in others. Validation verifies that live participating cells are consistent with any
 * single-SSTable source and re-evaluates the retrieved row against the prepared multi-column query
 * so concurrent updates or deletes never emit non-matching rows or stale scores.
 */
public final class PrimaryKeyWithMultiColumnScore extends PrimaryKeyWithScore
{
    private final List<IndexContext> contexts;
    private final MultiColumnBM25Query.Prepared prepared;
    private float validatedScore;

    /** Creates a key scored directly from a single SSTable. */
    public PrimaryKeyWithMultiColumnScore(IndexContext primaryContext,
                                          List<IndexContext> contexts,
                                          SSTableId<?> source,
                                          PrimaryKey primaryKey,
                                          float indexScore,
                                          MultiColumnBM25Query.Prepared prepared)
    {
        super(primaryContext, source, primaryKey, indexScore, false);
        this.contexts = contexts;
        this.prepared = prepared;
        this.validatedScore = indexScore;
    }

    /** Creates a key scored directly from a single memtable. */
    public PrimaryKeyWithMultiColumnScore(IndexContext primaryContext,
                                          List<IndexContext> contexts,
                                          Memtable source,
                                          PrimaryKey primaryKey,
                                          float indexScore,
                                          MultiColumnBM25Query.Prepared prepared)
    {
        super(primaryContext, source, primaryKey, indexScore);
        this.contexts = contexts;
        this.prepared = prepared;
        this.validatedScore = indexScore;
    }

    /** Creates a key scored from the reconciled live row across all memtables and SSTables. */
    public PrimaryKeyWithMultiColumnScore(IndexContext primaryContext,
                                          List<IndexContext> contexts,
                                          PrimaryKey primaryKey,
                                          float indexScore,
                                          MultiColumnBM25Query.Prepared prepared)
    {
        super(primaryContext, primaryKey, indexScore);
        this.contexts = contexts;
        this.prepared = prepared;
        this.validatedScore = indexScore;
    }

    @Override
    public boolean isIndexDataValid(Row row, long nowInSecs)
    {
        // As for other searches of one column, a cell from the source is taken for the scored one.
        if (contexts.size() == 1 && sourceTable != null && !prepared.hasPatternOptions())
            return super.isIndexDataValid(row, nowInSecs);

        if (row.isStatic())
            return true;

        boolean hasLiveColumn = false;
        for (int i = 0; i < contexts.size(); i++)
        {
            Cell<?> cell = row.getCell(contexts.get(i).getDefinition());
            if (cell == null || !cell.isLive(nowInSecs))
                continue;
            hasLiveColumn = true;
            if (sourceTable != null && cell instanceof CellWithSource && !sourceTable.equals(((CellWithSource<?>) cell).sourceTable()))
                return false;
        }
        if (!hasLiveColumn)
            return false;

        // TopKProcessor.filter takes the first LIMIT valid rows in descending indexScore order without
        // re-sorting, so reject a row whose live score decreased under a concurrent update rather than
        // allowing a stale lower-scoring row to displace higher-scoring candidates behind it.
        float liveScore = prepared.scoreRow(primaryKey.partitionKey(), row, nowInSecs, prepared.createDocAnalyzers());
        if (Float.isNaN(liveScore) || liveScore < indexScore)
            return false;
        validatedScore = liveScore;
        return true;
    }

    @Override
    public float getExactScore(Orderer orderer, Row row)
    {
        return validatedScore;
    }

    @Override
    public int compareTo(PrimaryKey o)
    {
        int cmp = super.compareTo(o);
        if (cmp != 0)
            return cmp;
        return primaryKey.compareTo(((PrimaryKeyWithSortKey) o).primaryKey());
    }

    public static long maxLiveColumnTimestamp(Row row, List<IndexContext> contexts, long nowInSec)
    {
        long maxTs = Long.MIN_VALUE;
        for (int i = 0; i < contexts.size(); i++)
        {
            Cell<?> cell = row.getCell(contexts.get(i).getDefinition());
            if (cell != null && cell.isLive(nowInSec) && cell.timestamp() > maxTs)
                maxTs = cell.timestamp();
        }
        return maxTs != Long.MIN_VALUE ? maxTs : row.primaryKeyLivenessInfo().timestamp();
    }
}
