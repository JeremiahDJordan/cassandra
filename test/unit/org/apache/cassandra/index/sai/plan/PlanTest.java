/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.PhraseQuery;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.LongIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.assertj.core.api.Assertions;
import org.mockito.Mockito;

import static java.lang.Math.ceil;
import static java.lang.Math.round;
import static org.apache.cassandra.index.sai.plan.Plan.CostCoefficients.ANN_EDGELIST_COST;
import static org.apache.cassandra.index.sai.plan.Plan.CostCoefficients.ANN_SIMILARITY_COST;
import static org.apache.cassandra.index.sai.plan.Plan.CostCoefficients.ROW_COST;
import static org.apache.cassandra.index.sai.plan.Plan.CostCoefficients.SAI_KEY_COST;
import static org.apache.cassandra.index.sai.plan.Plan.CostCoefficients.SAI_OPEN_COST;
import static org.junit.Assert.*;

public class PlanTest
{
    private static final String KEYSPACE = "ks";
    private static final Orderer annOrderer = annOrderer();
    private static final Orderer bm25Orderer = bm25Orderer();

    @BeforeClass
    public static void setupDD()
    {
        Plan.hitRateSupplier = () -> 1.0;
    }

    private static Orderer annOrderer()
    {
        IndexContext context = Mockito.mock(IndexContext.class);
        Mockito.when(context.version()).thenAnswer(invocation -> Version.current(KEYSPACE));
        Orderer orderer = Mockito.mock(Orderer.class, Mockito.withSettings().useConstructor(context, Operator.ANN, null, null));
        Mockito.when(orderer.isANN()).thenReturn(true);
        Mockito.when(orderer.toString(Redaction.REDACT)).thenReturn("ORDER BY v ANN OF ?");
        Mockito.when(orderer.toString(Redaction.NONE)).thenReturn("ORDER BY v ANN OF X");
        return orderer;
    }

    private static Orderer bm25Orderer()
    {
        Orderer orderer = Mockito.mock(Orderer.class);
        Mockito.when(orderer.isBM25()).thenReturn(true);
        Mockito.when(orderer.toString(Redaction.REDACT)).thenReturn("ORDER BY v BM25 OF ?");
        Mockito.when(orderer.toString(Redaction.NONE)).thenReturn("ORDER BY v BM25 OF 'test'");
        Mockito.when(orderer.getQueryTerms()).thenReturn(List.of());
        return orderer;
    }

    private static final RowFilter.Expression pred1 = filterPred("pred1", Operator.LT);
    private static final RowFilter.Expression pred2 = filterPred("pred2", Operator.LT);
    private static final RowFilter.Expression pred3 = filterPred("pred3", Operator.LT);
    private static final RowFilter.Expression pred4 = filterPred("pred4", Operator.LT);

    private static final Expression saiPred1 = saiPred("pred1", Expression.Op.RANGE, false);
    private static final  Expression saiPred2 = saiPred("pred2", Expression.Op.RANGE, false);
    private static final  Expression saiPred3 = saiPred("pred3", Expression.Op.RANGE, false);
    private static final  Expression saiPred4 = saiPred("pred4", Expression.Op.RANGE, true);

    private static final RowFilter rowFilter1 = RowFilter.builder(true).add(pred1).build();
    private static final RowFilter rowFilter12 = RowFilter.builder(true).add(pred1).add(pred2).build();
    private static final RowFilter rowFilter123 = RowFilter.builder(true).add(pred1).add(pred2).add(pred3).build();

    private final Plan.TableMetrics table1M = new Plan.TableMetrics(1_000_000, 7, 128, 3);
    private final Plan.TableMetrics table10M = new Plan.TableMetrics(10_000_000, 7, 128, 8);

    private final Plan.Factory factory = new Plan.Factory(KEYSPACE, table1M, new CostEstimator(table1M), IndexHints.NONE);


    static {
        // For consistent display of plan trees
        Locale.setDefault(Locale.ENGLISH);
    }

    private static Expression saiPred(String column, Expression.Op operation, boolean isLiteral)
    {
        Expression pred = Mockito.mock(Expression.class);
        Mockito.when(pred.toString(false)).thenReturn(operation.toString() + '(' + column + ", X)");
        Mockito.when(pred.toString(true)).thenReturn(operation.toString() + '(' + column + ", ?)");
        Mockito.when(pred.getIndexName()).thenReturn(column + "_idx");
        Mockito.when(pred.getOp()).thenReturn(operation);
        Mockito.when(pred.isLiteral()).thenReturn(isLiteral);
        return pred;
    }

    private static RowFilter.Expression filterPred(String column, Operator operation)
    {
        RowFilter.Expression pred = Mockito.mock(RowFilter.Expression.class);
        Mockito.when(pred.toCQLString(Redaction.NONE)).thenReturn(column + ' ' + operation + " X");
        Mockito.when(pred.toCQLString(Redaction.REDACT)).thenReturn(column + ' ' + operation + " ?");
        Mockito.when(pred.operator()).thenReturn(operation);
        return pred;
    }

    @Test
    public void empty()
    {
        Plan.KeysIteration plan = factory.indexScan(saiPred1, 0);
        assertTrue(plan instanceof Plan.NumericIndexScan);
        assertEquals(0.0, plan.expectedKeys(), 0.01);
        assertEquals(0.0, plan.estimatedKeysToIterate(), 0.01);
        assertEquals(0.0, plan.selectivity(), 0.01);
        assertEquals(0.0, plan.costPerKey(), 0.01);
    }

    @Test
    public void single()
    {
        Plan.KeysIteration plan = factory.indexScan(saiPred1, (long)(0.5 * factory.tableMetrics.rows));
        assertTrue(plan instanceof Plan.NumericIndexScan);
        assertEquals(0.5 * factory.tableMetrics.rows, plan.expectedKeys(), 0.01);
        assertEquals(0.5, plan.selectivity(), 0.01);
        assertEquals(8.0, plan.costPerKey(), 0.01);
    }

    /**
     * The keys of a filter are cheap from one source, but the same number of keys merged from several costs more than
     * reading rows in order until enough of them match.
     */
    @Test
    public void filterThenSortDependsOnMergedSources()
    {
        assertTrue(sortsKeysOfFilter(1));
        assertFalse(sortsKeysOfFilter(4));
    }

    private static boolean sortsKeysOfFilter(int mergedSources)
    {
        Orderer orderer = Mockito.mock(Orderer.class);
        Mockito.when(orderer.getIndexName()).thenReturn("ord_idx");
        Plan.TableMetrics table = new Plan.TableMetrics(1_000_000, 10, 200, 4);
        CostEstimator estimator = new CostEstimator(table, 4, 4, 32_768)
        {
            @Override
            public int mergedKeySources(Expression predicate, Plan.DataScope scope)
            {
                return mergedSources;
            }
        };
        Plan.Factory factory = new Plan.Factory(KEYSPACE, table, estimator, IndexHints.NONE);
        Plan.KeysIteration keys = factory.sort(factory.indexScan(saiPred1, 10_000), orderer);
        return factory.limit(factory.recheckFilter(rowFilter1, factory.fetch(keys)), 10)
                      .optimize()
                      .contains(node -> node instanceof Plan.KeysSort);
    }

    @Test
    public void intersection()
    {
        Plan.KeysIteration a1 = factory.indexScan(saiPred1, (long)(0.2 * factory.tableMetrics.rows));
        Plan.KeysIteration a2 = factory.indexScan(saiPred2, (long)(0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration plan1 = factory.intersection(Lists.newArrayList(a1, a2));

        assertTrue(plan1 instanceof Plan.Intersection);
        assertEquals(0.1, plan1.selectivity(), 0.01);
        assertTrue(plan1.costPerKey() > a1.costPerKey());
        assertTrue(plan1.costPerKey() > a2.costPerKey());

        Plan.KeysIteration b1 = factory.indexScan(saiPred1, (long)(0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration b2 = factory.indexScan(saiPred2, (long)(0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration plan2 = factory.intersection(Lists.newArrayList(b1, b2));

        assertTrue(plan2 instanceof Plan.Intersection);
        assertEquals(0.0001, plan2.selectivity(), 1e-9);
        assertEquals(0.0001 * factory.tableMetrics.rows, plan2.expectedKeys(), 1e-9);
        assertTrue(plan2.costPerKey() > plan1.costPerKey());
    }

    @Test
    public void intersectionWithEmpty()
    {
        Plan.KeysIteration a1 = factory.indexScan(saiPred1, 0);
        Plan.KeysIteration a2 = factory.indexScan(saiPred2, (long)(0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.intersection(Lists.newArrayList(a1, a2));
        assertEquals(0.0, plan.selectivity(), 0.0001);
        assertEquals(0.0, plan.expectedKeys(), 0.0001);

        // There should be no cost of iterating the iterator a2,
        // because there are no keyst to match on the left side (a1) and the intersection loop would exit early
        assertEquals(plan.fullCost(), 2 * factory.tableMetrics.sstables * SAI_OPEN_COST, 0.0001);
    }

    @Test
    public void intersectionWithNothing()
    {
        Plan.KeysIteration a1 = factory.nothing;
        Plan.KeysIteration a2 = factory.indexScan(saiPred2, (long)(0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.intersection(Lists.newArrayList(a1, a2));
        assertEquals(0.0, plan.selectivity(), 0.0001);
        assertEquals(0.0, plan.expectedKeys(), 0.0001);
        assertTrue(plan.fullCost() <= SAI_KEY_COST * 2);
    }

    @Test
    public void intersectionWithEverything()
    {
        Plan.KeysIteration a1 = factory.everything;
        Plan.KeysIteration a2 = factory.indexScan(saiPred2, (long)(0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.intersection(Lists.newArrayList(a1, a2));
        assertSame(a2, plan);

        assertSame(factory.everything, factory.intersection(Lists.newArrayList()));
        assertSame(factory.everything, factory.intersection(Lists.newArrayList(factory.everything)));
        assertSame(factory.everything, factory.intersection(Lists.newArrayList(factory.everything, factory.everything)));
    }

    @Test
    public void intersectionWithUnion()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration u = factory.union(Lists.newArrayList(s2, s3));
        Plan.KeysIteration i1 = factory.intersection(Lists.newArrayList(s1, u));
        Plan.KeysIteration i2 = factory.intersection(Lists.newArrayList(s1, s2));
        assertTrue(i1.initCost() > i2.initCost());
        assertTrue(i1.fullCost() > i2.fullCost());
    }

    @Test
    public void nestedIntersections()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration nested = factory.intersection(Lists.newArrayList(s2, s3));
        Plan.KeysIteration i1 = factory.intersection(Lists.newArrayList(s1, nested));
        Plan.KeysIteration i2 = factory.intersection(Lists.newArrayList(s1, s2, s3));
        assertEquals(i1.initCost(), i2.initCost(), 0.01);
        assertEquals(i1.fullCost(), i2.fullCost(), 0.01);
    }

    @Test
    public void rangeScanVsPointLookupIntersection()
    {
        // Intersecting range scans is

        Plan.KeysIteration n1 = factory.indexScan(saiPred("a", Expression.Op.RANGE, false),
                                                         (long)(0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration n2 = factory.indexScan(saiPred("b", Expression.Op.RANGE, false),
                                                         (long)(0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration ni = factory.intersection(Lists.newArrayList(n1, n2));

        Plan.KeysIteration l1 = factory.indexScan(saiPred("c", Expression.Op.EQ, true),
                                                         (long)(0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration l2 = factory.indexScan(saiPred("d", Expression.Op.EQ, true),
                                                         (long)(0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration li = factory.intersection(Lists.newArrayList(l1, l2));

        assertEquals(li.expectedKeys(), ni.expectedKeys(), 0.01);

        assertTrue(li.fullCost() < ni.fullCost());
    }

    @Test
    public void intersectThree()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.8 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, (long) (0.8 * factory.tableMetrics.rows));
        Plan.KeysIteration intersect2 = factory.intersection(Lists.newArrayList(s1, s2));
        Plan.KeysIteration intersect3 = factory.intersection(Lists.newArrayList(s1, s2, s3));

        assertTrue(intersect3 instanceof Plan.Intersection);
        assertEquals(0.32, intersect3.selectivity(), 0.01);
        assertEquals(0.32 * factory.tableMetrics.rows, intersect3.expectedKeys(), 0.01);
        assertTrue(intersect3.fullCost() > intersect2.fullCost());
    }

    @Test
    public void union()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.union(Lists.newArrayList(s1, s2));

        assertTrue(plan instanceof Plan.Union);
        assertEquals(0.75, plan.selectivity(), 0.01);
        assertEquals(0.75 * factory.tableMetrics.rows, plan.expectedKeys(), 0.01);
        assertEquals(10.67, plan.costPerKey(), 0.01);
        assertTrue(plan.fullCost() >= s1.fullCost() + s2.fullCost());
    }

    @Test
    public void unionWithNoting()
    {
        Plan.KeysIteration s1 = factory.nothing;
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.union(Lists.newArrayList(s1, s2));

        assertSame(s2, plan);
        assertSame(factory.nothing, factory.union(Collections.emptyList()));
    }

    @Test
    public void unionWithEverything()
    {
        Plan.KeysIteration s1 = factory.everything;
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.union(Lists.newArrayList(s1, s2));

        assertSame(factory.everything, plan);
    }

    @Test
    public void fetch()
    {
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.RowsIteration s = factory.fetch(i);
        assertEquals(0.5 * factory.tableMetrics.rows, s.expectedRows(), 0.01);
        assertEquals(0.5 * factory.tableMetrics.rows, s.estimatedRowsToFetch(), 0.01);
        assertTrue(s.fullCost() > 0.5 * factory.tableMetrics.rows * (SAI_KEY_COST + ROW_COST));
    }

    @Test
    public void limit()
    {
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.RowsIteration s = factory.fetch(i);
        Plan.RowsIteration l = factory.limit(s, 10);
        assertEquals(10, l.expectedRows(), 0.01);
        assertTrue(l.fullCost() < s.fullCost());
    }

    @Test
    public void filter()
    {
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.RowsIteration s = factory.fetch(i);
        Plan.RowsIteration f = factory.filter(RowFilter.builder(true).add(pred1).build(), s, 0.25);
        assertEquals(0.25 * factory.tableMetrics.rows, f.expectedRows(), 0.01);
        assertEquals(0.25, f.selectivity(), 0.01);
        assertTrue(f.costPerRow() > s.costPerRow());
    }

    @Test
    public void filterAndLimit()
    {
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.RowsIteration s = factory.fetch(i);
        Plan.RowsIteration f = factory.filter(RowFilter.builder(true).add(pred1).build(), s, 0.25);
        Plan.RowsIteration l = factory.limit(f, 10);
        assertEquals(10, l.expectedRows(), 0.01);
        assertEquals(l.costPerRow(), f.costPerRow(), 0.01);
    }

    @Test
    public void annSort()
    {
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration s = factory.sort(i, annOrderer);

        assertEquals(0.5 * factory.tableMetrics.rows, s.expectedKeys(), 0.01);
        assertEquals(0.5 * factory.tableMetrics.rows, s.estimatedKeysToIterate(), 0.01);
        assertTrue(s.initCost() >= i.fullCost());
    }

    @Test
    public void annSortFilterLimit()
    {
        int limit = 10;
        double selectivity = 0.2;

        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (selectivity * factory.tableMetrics.rows));
        Plan.KeysIteration s = factory.sort(i, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(s);
        Plan.RowsIteration f = factory.filter(rowFilter1, fetch, selectivity);
        Plan.RowsIteration plan = factory.limit(f, limit);

        // getTopKRows limit must be set to the same as the query limit
        // because we're getting top of the rows already prefiltered by the index:
        Plan.Executor executor = Mockito.mock(Plan.Executor.class);
        Objects.requireNonNull(plan.firstNodeOfType(Plan.KeysIteration.class)).execute(executor);
        Mockito.verify(executor, Mockito.times(1)).getTopKRows((KeyRangeIterator) Mockito.any(), Mockito.eq(limit));
    }

    @Test
    public void annSwitchedScanLimitAtMostTheCap()
    {
        // 1% of the rows match, 10,000 keys, so a planned sort-then-filter scan of LIMIT 10 asks for 1,000 rows
        double selectivity = 0.01;
        Plan.KeysIteration i = factory.indexScan(saiPred1, (long) (selectivity * factory.tableMetrics.rows));
        Plan.RowsIteration plan = factory.limit(factory.filter(rowFilter1, factory.fetch(factory.sort(i, annOrderer)), selectivity), 10);
        Plan.KeysSort sort = Objects.requireNonNull(plan.firstNodeOfType(Plan.KeysSort.class));

        assertEquals(1000, sort.calculateSortThenFilterSoftLimit(10, 5000));
        assertEquals(100, sort.calculateSortThenFilterSoftLimit(10, 100));
        // the soft limit of the sort itself can be above the cap, whether or not the planner expects more keys
        assertEquals(100, sort.calculateSortThenFilterSoftLimit(2000, 100));
        assertEquals(15_000, sort.calculateSortThenFilterSoftLimit(20_000, 15_000));
    }

    @Test
    public void annScan()
    {
        Plan.KeysIteration i = factory.sort(factory.everything, annOrderer);
        assertEquals(factory.tableMetrics.rows, i.expectedKeys(), 0.01);
        assertEquals(factory.tableMetrics.rows, i.estimatedKeysToIterate(), 0.01);
        assertEquals(i.initCost() + factory.costEstimator.estimateAnnSearchCost(annOrderer, (int) ceil(i.expectedKeys()), factory.tableMetrics.rows), i.fullCost(), 0.01);
    }

    @Test
    public void annScanFilterLimit()
    {
        int limit = 10;
        double selectivity = 0.2;

        Plan.KeysIteration s = factory.sort(factory.everything, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(s);
        Plan.RowsIteration f = factory.filter(rowFilter1, fetch, selectivity);
        Plan.RowsIteration plan = factory.limit(f, limit);

        // getTopKRows limit must be adjusted by dividing by predicate selectivity, because we're postfiltering,
        // and the postfilter will reject many rows:
        Plan.Executor executor = Mockito.mock(Plan.Executor.class);
        Objects.requireNonNull(plan.firstNodeOfType(Plan.KeysIteration.class)).execute(executor);
        Mockito.verify(executor, Mockito.times(1)).getTopKRows((Expression) Mockito.any(), Mockito.eq((int) round(limit / selectivity)));
    }

    @Test
    public void annScanOfEmptyTable()
    {
        Plan.TableMetrics emptyTable = new Plan.TableMetrics(0, 0, 0, 0);
        Plan.Factory factory = new Plan.Factory(KEYSPACE, emptyTable, new CostEstimator(table1M), IndexHints.NONE);
        Plan.KeysIteration plan = factory.sort(factory.everything, annOrderer);
        assertEquals(0.0, plan.expectedKeys(), 0.01);
        assertEquals(1.0, plan.selectivity(), 0.01);
    }

    @Test
    public void bm25Scan()
    {
        double selectivity = 0.5;
        Plan.Factory factory = bm25Factory(selectivity);

        Plan.KeysIteration plan = factory.sort(factory.everything, bm25Orderer);

        assertTrue(plan instanceof Plan.Bm25IndexScan);
        Assertions.assertThat(selectivity).isEqualTo(plan.selectivity());
        Assertions.assertThat(selectivity * table1M.rows).isEqualTo(plan.expectedKeys());
    }

    @Test
    public void bm25ScanSelectivityLowerThanAnn()
    {
        // ANN has selectivity 1.0; BM25 with term filtering has selectivity < 1.0,
        // so its expected keys and full cost must be smaller.
        double selectivity = 0.5;
        Plan.Factory bm25Factory = bm25Factory(selectivity);

        Plan.KeysIteration bm25Plan = bm25Factory.sort(bm25Factory.everything, bm25Orderer);
        Plan.KeysIteration annPlan = factory.sort(factory.everything, annOrderer);

        Assertions.assertThat(bm25Plan.expectedKeys()).isLessThan(annPlan.expectedKeys());
        Assertions.assertThat(bm25Plan.fullCost()).isLessThan(annPlan.fullCost());
    }

    @Test
    public void bm25ScanHigherSelectivityHasHigherCost()
    {
        // A BM25 scan matching more rows must have a higher cost than one matching fewer rows.
        Plan.Factory factoryLow = bm25Factory(0.1);
        Plan.Factory factoryHigh = bm25Factory(0.5);

        Plan.KeysIteration planLow = factoryLow.sort(factoryLow.everything, bm25Orderer);
        Plan.KeysIteration planHigh = factoryHigh.sort(factoryHigh.everything, bm25Orderer);

        Assertions.assertThat(planHigh.fullCost()).isGreaterThan(planLow.fullCost());
    }

    private Plan.Factory bm25Factory(double selectivity)
    {
        Plan.CostEstimator estimator = new CostEstimator(table1M)
        {
            @Override
            public double estimateBM25Selectivity(Orderer ordering)
            {
                return selectivity;
            }
        };
        return new Plan.Factory(KEYSPACE, table1M, estimator, IndexHints.NONE);
    }

    @Test
    public void findNodeByType()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.2 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, (long) (0.1 * factory.tableMetrics.rows));
        RowFilter rowFilter = RowFilter.builder(true).add(pred1).add(pred2).add(pred3).build();

        Plan.KeysIteration union = factory.union(Lists.newArrayList(factory.intersection(Lists.newArrayList(s1, s2)), s3));
        Plan.KeysIteration sort = factory.sort(union, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration filter = factory.recheckFilter(rowFilter, fetch);
        Plan.RowsIteration limit = factory.limit(filter, 3);

        assertEquals(List.of(s2.id, s1.id, s3.id), ids(filter.nodesOfType(Plan.NumericIndexScan.class)));
        assertEquals(List.of(union.id), ids(filter.nodesOfType(Plan.Union.class)));
        assertEquals(List.of(fetch.id), ids(filter.nodesOfType(Plan.Fetch.class)));
        assertEquals(List.of(filter.id), ids(filter.nodesOfType(Plan.Filter.class)));

        // Nodes under limit may be different instances because of limit push-down:
        assertEquals(List.of(limit), limit.nodesOfType(Plan.Limit.class));
        assertEquals(1, limit.nodesOfType(Plan.Filter.class).size());
        assertEquals(1, limit.nodesOfType(Plan.Union.class).size());
    }


    @Test
    public void removeSubplan()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, 20);
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, 30);
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, 50);
        Plan.KeysIteration plan1 = factory.intersection(Lists.newArrayList(s1, s2, s3));
        Plan plan2 = plan1.removeRestriction(s2.id);

        assertNotSame(plan1, plan2);
        assertEquals(plan1.id, plan2.id);  // although the result plan is different object, the nodes must retain their ids
        assertTrue(plan2 instanceof Plan.Intersection);
        assertEquals(Lists.newArrayList(s1.id, s3.id), ids(plan2.subplans()));
        assertNotEquals(plan1.cost(), plan2.cost());

        Plan plan3 = plan2.removeRestriction(s1.id);
        assertEquals(s3.id, plan3.id);

        Plan plan4 = plan3.removeRestriction(s3.id);
        assertTrue(plan4 instanceof Plan.Everything);
    }

    @Test
    public void removeNestedSubplan()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, 50);
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, 30);
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, 80);
        Plan.KeysIteration s4 = factory.indexScan(saiPred4, 50);

        Plan.KeysIteration sub1 = factory.intersection(Lists.newArrayList(s1, s2));
        Plan.KeysIteration sub2 = factory.intersection(Lists.newArrayList(s3, s4));
        Plan.KeysIteration plan1 = factory.union(Lists.newArrayList(sub1, sub2));
        Plan plan2 = plan1.removeRestriction(s2.id).removeRestriction(s3.id);

        Plan reference = factory.union(Lists.newArrayList(s1, s4));

        assertNotSame(plan1, plan2);
        assertEquals(reference.cost(), plan2.cost());
        assertTrue(plan2 instanceof Plan.Union);
    }

    @Test
    public void intersectionClauseLimit()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, 3);
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, 4);
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, 1);
        Plan.KeysIteration s4 = factory.indexScan(saiPred4, 2);
        Plan.KeysIteration intersect = factory.intersection(Lists.newArrayList(s1, s2, s3, s4));
        Plan.RowsIteration plan = factory.limit(factory.fetch(intersect), 3);

        Plan plan4 = plan.limitIntersectedClauses(4);
        assertSame(plan, plan4);

        Plan plan3 = plan.limitIntersectedClauses(3);
        Plan.Intersection intersection3 = plan3.firstNodeOfType(Plan.Intersection.class);
        assertNotNull(intersection3);
        assertEquals(List.of(s3.id, s4.id, s1.id), ids(intersection3.subplans()));

        Plan plan2 = plan.limitIntersectedClauses(2);
        Plan.Intersection intersection2 = plan2.firstNodeOfType(Plan.Intersection.class);
        assertNotNull(intersection2);
        assertEquals(List.of(s3.id, s4.id), ids(intersection2.subplans()));

        Plan plan1 = plan.limitIntersectedClauses(1);
        Plan.Fetch fetch = plan1.firstNodeOfType(Plan.Fetch.class);
        assertNotNull(fetch);
        assertSame(s3.id, fetch.subplans().get(0).id);
    }

    @Test
    public void rangeIterator()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, 3);
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, 3);
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, 1);
        Plan.KeysIteration plan = factory.union(Lists.newArrayList(factory.intersection(Lists.newArrayList(s1, s2)), s3));

        Map<Expression, KeyRangeIterator> iterators = new HashMap<>();
        iterators.put(saiPred1, new LongIterator(new long[] { 1L, 2L, 3L }));
        iterators.put(saiPred2, new LongIterator(new long[] { 1L, 2L, 5L }));
        iterators.put(saiPred3, new LongIterator(new long[] { 100L }));

        Plan.Executor executor = new Plan.Executor()
        {
            @Override
            public Iterator<? extends PrimaryKey> getKeysFromIndex(Expression predicate)
            {
                return iterators.get(predicate);
            }

            @Override
            public Iterator<? extends PrimaryKey> getTopKRows(Expression predicate, int softLimit)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Iterator<PrimaryKeyWithSortKey> getTopKRows(KeyRangeIterator keys, int softLimit)
            {
                throw new UnsupportedOperationException();
            }
        };

        KeyRangeIterator iterator = (KeyRangeIterator) plan.execute(executor);
        assertEquals(LongIterator.convert(1L, 2L, 100L), LongIterator.convert(iterator));
    }

    @Test
    public void builder()
    {
        Plan plan1 = factory.intersectionBuilder()
                            .add(factory.indexScan(saiPred1, 50))
                            .add(factory.indexScan(saiPred2, 50))
                            .build();
        assertTrue(plan1 instanceof Plan.Intersection);
        assertEquals(2, plan1.subplans().size());

        Plan plan2 = factory.unionBuilder()
                            .add(factory.indexScan(saiPred3, 50))
                            .add(factory.indexScan(saiPred4, 50))
                            .build();
        assertTrue(plan2 instanceof Plan.Union);
        assertEquals(2, plan2.subplans().size());
    }

    @Test
    public void prettyPrint()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.002 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred4, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration union = factory.union(Lists.newArrayList(factory.intersection(Lists.newArrayList(s1, s2)), s3));
        Plan.KeysIteration sort = factory.sort(union, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration filter = factory.recheckFilter(RowFilter.builder(true).add(pred1).add(pred2).add(pred4).build(), fetch);
        Plan.RowsIteration limit = factory.limit(filter, 3);

        String expectedPlan = "Limit 3 (rows: 3.0, cost/row: 3895.8, cost: 83671.3..95358.7)\n" +
                              " └─ Filter pred1 < %s AND pred2 < %<s AND pred4 < %<s (sel: 1.000000000) (rows: 3.0, cost/row: 3895.8, cost: 83671.3..95358.7)\n" +
                              "     └─ Fetch (rows: 3.0, cost/row: 3895.8, cost: 83671.3..95358.7)\n" +
                              "         └─ KeysSort (keys: 3.0, cost/key: 3792.4, cost: 83671.3..95048.4)\n" +
                              "            ORDER BY v ANN OF %<s\n" +
                              "             └─ Union (keys: 1999.0, cost/key: 34.5, cost: 13500.0..82501.3)\n" +
                              "                 ├─ Intersection (keys: 1000.0, cost/key: 61.0, cost: 9000.0..70001.3)\n" +
                              "                 │   ├─ NumericIndexScan of pred2_idx (sel: 0.002000000, step: 1.0) (keys: 2000.0, cost/key: 8.0, cost: 4500.0..20500.0)\n" +
                              "                 │   │  predicate: RANGE(pred2, %<s)\n" +
                              "                 │   └─ NumericIndexScan of pred1_idx (sel: 0.500000000, step: 250.0) (keys: 2000.0, cost/key: 22.5, cost: 4500.0..49501.3)\n" +
                              "                 │      predicate: RANGE(pred1, %<s)\n" +
                              "                 └─ LiteralIndexScan of pred4_idx (sel: 0.001000000, step: 1.0) (keys: 1000.0, cost/key: 8.0, cost: 4500.0..12500.0)\n" +
                              "                    predicate: RANGE(pred4, %<s)\n";

        assertEquals(String.format(expectedPlan, 'X'), limit.toStringRecursive(Redaction.NONE));
        assertEquals(String.format(expectedPlan, '?'), limit.toStringRecursive(Redaction.REDACT));
    }

    @Test
    public void removeNeedlessIntersections()
    {
        // If one of the intersection branches has bad selectivity (here 90%), then performing the intersection
        // makes no sense, because it will cause more effort to perform the intersection than to fetch the additional
        // rows that weren't filtered out
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.99 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration s3 = factory.indexScan(saiPred3, (long) (0.95 * factory.tableMetrics.rows));
        Plan.KeysIteration s4 = factory.indexScan(saiPred4, (long) (0.97 * factory.tableMetrics.rows));
        Plan.KeysIteration intersect = factory.intersection(Lists.newArrayList(s1, s2, s3, s4));
        Plan.RowsIteration origPlan = factory.fetch(intersect);

        Plan optimizedPlan = origPlan.optimize();
        assertEquals(List.of(s2.id, s3.id, s4.id, s1.id), ids(intersect.subplans())); // subplans must be sorted by selectivity
        assertEquals(List.of(s2.id), ids(optimizedPlan.subplans())); // look ma, no intersection under the fetch node
    }

    @Test
    public void optimizeIntersectionWithEmpty()
    {
        Plan.KeysIteration a1 = factory.indexScan(saiPred1, 0);
        Plan.KeysIteration a2 = factory.indexScan(saiPred2, (long)(0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration plan = factory.intersection(Lists.newArrayList(a1, a2));
        Plan optimized = plan.optimize();
        assertEquals(optimized.id, a1.id);
    }

    @Test
    public void leaveGoodIntersection()
    {
        // If both intersection selectivities are good, then the intersection shouldn't be removed at all
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.0001 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.2 * factory.tableMetrics.rows));
        Plan.KeysIteration intersect = factory.intersection(Lists.newArrayList(s1, s2));
        Plan.RowsIteration origPlan = factory.fetch(intersect);

        Plan optimizedPlan = origPlan.optimize();
        assertSame(origPlan, optimizedPlan);
    }

    @Test
    public void removeNeedlessIntersectionUnderFilter()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.0001 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.9 * factory.tableMetrics.rows));
        Plan.KeysIteration intersect = factory.intersection(Lists.newArrayList(s1, s2));
        Plan.RowsIteration fetch = factory.fetch(intersect);
        RowFilter rowFilter = RowFilter.builder(true).add(pred1).add(pred2).build();
        Plan.RowsIteration origPlan = factory.recheckFilter(rowFilter, fetch);

        Plan.RowsIteration optimizedPlan = (Plan.RowsIteration) origPlan.optimize();
        assertFalse(optimizedPlan.contains(p -> p instanceof Plan.Intersection));
        assertEquals(origPlan.cost().expectedRows, optimizedPlan.cost().expectedRows, 0.001);
    }

    @Test
    public void leaveGoodIntersectionUnderFilter()
    {
        Plan.KeysIteration s1 = factory.indexScan(saiPred1, (long) (0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration s2 = factory.indexScan(saiPred2, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration intersect = factory.intersection(Lists.newArrayList(s1, s2));
        Plan.RowsIteration fetch = factory.fetch(intersect);
        RowFilter rowFilter = RowFilter.builder(true).add(pred1).add(pred2).build();
        Plan.RowsIteration origPlan = factory.recheckFilter(rowFilter, fetch);

        Plan optimizedPlan = origPlan.optimize();
        assertSame(origPlan, optimizedPlan);
    }

    @Test
    public void replaceAnnSortWithAnnScan()
    {
        // This is a simulation of a typical hybrid vector query
        // SELECT * FROM ... WHERE matches_lot_of_rows ORDER BY v ANN OF ... LIMIT n;
        // If the predicate matches a significant portion of the data and n is small,
        // then we should switch to scanning the ANN index only and post-filtering.
        // This allows us to perform such query lazily and the cost should be proportional to n.
        // Important: this requires hight number of rows in the table, so that the cost of fetching all keys from the index
        // is significantly larger than the cost of fetching a few result rows from storage.
        Plan.KeysIteration indexScan = factory.indexScan(saiPred1, (long) (0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration sort = factory.sort(indexScan, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter1, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        assertTrue(optimizedPlan.contains(p -> p instanceof Plan.AnnIndexScan));

        // The optimized plan should finish before the original plan even gets the first row out ;)
        assertTrue(optimizedPlan.cost().fullCost() < origPlan.cost().initCost());
    }

    @Test
    public void notReplaceAnnSortWithAnnScan()
    {
        // Test for CNDB-9898
        Plan.KeysIteration indexScan = factory.indexScan(saiPred1, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration sort = factory.sort(indexScan, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter1, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 1);

        Plan optimizedPlan = origPlan.optimize();
        assertFalse(optimizedPlan.contains(p -> p instanceof Plan.AnnIndexScan));
        assertTrue(optimizedPlan.contains(p -> p instanceof Plan.KeysSort));
    }


    @Test
    public void replaceIntersectionAndAnnSortWithAnnScan()
    {
        // Similar like the previous test, but now with an intersection:
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.1 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2));
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter12, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        assertTrue(optimizedPlan.contains(p -> p instanceof Plan.AnnIndexScan));

        // The optimized plan should finish before the original plan even gets the first row out ;)
        assertTrue(optimizedPlan.cost().fullCost() < origPlan.cost().initCost());
    }

    @Test
    public void removeIntersectionBelowAnnSort()
    {
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.9 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2));
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter12, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        assertFalse(optimizedPlan.contains(p -> p instanceof Plan.Intersection));  // no intersection
        assertFalse(optimizedPlan.contains(p -> p instanceof Plan.AnnIndexScan));    // no direct ANN index scan
        assertTrue(optimizedPlan.contains(p -> p instanceof Plan.KeysSort));
        assertTrue(optimizedPlan.contains(p -> p instanceof Plan.NumericIndexScan));
    }

    @Test
    public void reduceNumberOfIntersectionsBelowAnnSort()
    {
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan3 = factory.indexScan(saiPred3, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2, indexScan3));
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter123, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();

        Plan.Intersection optimizedIntersection = optimizedPlan.firstNodeOfType(Plan.Intersection.class);
        assertNotNull(optimizedIntersection);
        assertEquals(List.of(indexScan1.id, indexScan2.id), ids(optimizedIntersection.subplans()));
    }

    @Test
    public void leaveThreeIntersectionsBelowAnnSort()
    {
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan3 = factory.indexScan(saiPred3, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2, indexScan3));
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter123, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        Plan.Intersection optimizedIntersection = optimizedPlan.firstNodeOfType(Plan.Intersection.class);
        assertNotNull(optimizedIntersection);
        assertEquals(List.of(indexScan1.id, indexScan2.id, indexScan3.id), ids(optimizedIntersection.subplans()));
    }

    @Test
    public void leaveIntersectionsBelowAnnSort()
    {
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.001 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2));
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter12, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();


        assertSame(origPlan, optimizedPlan);
    }

    @Test
    public void optimizeIntersectionsUnderLimit()
    {
        testIntersectionsUnderLimit(table10M, List.of(0.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0, 0.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0, 0.1), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0, 0.0, 0.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0, 0.0, 0.1), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0, 0.0, 0.0, 0.0), List.of(1));

        testIntersectionsUnderLimit(table1M, List.of(1.0), List.of(1));
        testIntersectionsUnderLimit(table1M, List.of(0.5), List.of(1));
        testIntersectionsUnderLimit(table1M, List.of(0.1), List.of(1));
        testIntersectionsUnderLimit(table1M, List.of(0.0), List.of(1));

        testIntersectionsUnderLimit(table10M, List.of(1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.5), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.1), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0), List.of(1));


        testIntersectionsUnderLimit(table10M, List.of(0.1, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.02), List.of(1));

        testIntersectionsUnderLimit(table10M, List.of(0.9, 0.9), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.2, 0.2), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.1), List.of(1));

        testIntersectionsUnderLimit(table10M, List.of(0.01, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 1.0), List.of(1));

        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.1, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.1, 0.5), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.1, 0.2), List.of(1, 2));
        testIntersectionsUnderLimit(table10M, List.of(0.1, 0.1, 0.1), List.of(1, 2));

        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 1.0), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.5), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.2), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.1), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.05), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.02), List.of(2, 3));
        testIntersectionsUnderLimit(table10M, List.of(0.01, 0.01, 0.01), List.of(3));

        testIntersectionsUnderLimit(table10M, List.of(0.001, 1.0, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.7, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.5, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.2, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.1, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.05, 1.0), List.of(1, 2));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.02, 1.0), List.of(1, 2));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.001, 1.0), List.of(2));

        testIntersectionsUnderLimit(table10M, List.of(0.0001, 1.0, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.5, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.2, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.1, 1.0), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.05), List.of(1));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.02, 1.0), List.of(1, 2));
        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.001, 1.0), List.of(2));


        testIntersectionsUnderLimit(table10M, List.of(0.0001, 0.0001, 0.0001), List.of(2));
        testIntersectionsUnderLimit(table10M, List.of(0.001, 0.001, 0.001), List.of(2, 3));
        testIntersectionsUnderLimit(table10M, List.of(0.002, 0.002, 0.002), List.of(3));
        testIntersectionsUnderLimit(table10M, List.of(0.005, 0.005, 0.005), List.of(3));
        testIntersectionsUnderLimit(table10M, List.of(0.008, 0.008, 0.008), List.of(3));
    }

    private void testIntersectionsUnderLimit(Plan.TableMetrics metrics, List<Double> selectivities, List<Integer> expectedIndexScanCount)
    {
        Plan.Factory factory = new Plan.Factory(KEYSPACE, metrics, new CostEstimator(metrics), IndexHints.NONE);
        List<Plan.KeysIteration> indexScans = new ArrayList<>(selectivities.size());
        RowFilter.Builder rowFilterBuilder = RowFilter.builder(true);
        RowFilter.Expression[] predicates = new RowFilter.Expression[] { pred1, pred2, pred3, pred4 };
        Expression[] saiPredicates = new Expression[] { saiPred1, saiPred2, saiPred3, saiPred4 };
        for (int i = 0; i < selectivities.size(); i++)
        {
            indexScans.add(factory.indexScan(saiPredicates[i], (long) (selectivities.get(i) * metrics.rows)));
            rowFilterBuilder.add(predicates[i]);
        }

        Plan.KeysIteration intersection = factory.intersection(indexScans);
        Plan.RowsIteration fetch = factory.fetch(intersection);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilterBuilder.build(), fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        List<Plan.IndexScan> resultIndexScans = optimizedPlan.nodesOfType(Plan.IndexScan.class);
        assertTrue("original:\n" + origPlan.toStringRecursive(Redaction.REDACT) + "optimized:\n" + optimizedPlan.toStringRecursive(Redaction.REDACT),
                     expectedIndexScanCount.contains(resultIndexScans.size()));
    }

    @Test
    public void optimizeIntersectionsUnderAnnSort()
    {
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0, 0.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0, 0.0, 0.1), List.of(1));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(1.0), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.05), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.02), List.of(0, 1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01), List.of(0, 1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0001), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.00001), List.of(1));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.9, 0.9), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 0.9), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.9), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.1), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.002), List.of(2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.001), List.of(2));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.5), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.2), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.1), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.05), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.02), List.of(1, 2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.001), List.of(2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0001, 0.0001), List.of(2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.00001, 0.00001), List.of(2));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 1.0, 1.0), List.of(0));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 0.1, 1.0), List.of(0, 1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 0.1, 1.0), List.of(0, 1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 0.1, 0.5), List.of(0, 1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.1, 0.1, 0.2), List.of(0, 1));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 1.0, 1.0), List.of(0, 1));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.5), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.2), List.of(1, 2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.1), List.of(2, 3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.05), List.of(3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.02), List.of(3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.01), List.of(3));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 1.0, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.5, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.2, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.1, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.05, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.02, 1.0), List.of(1, 2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.01, 1.0), List.of(2));

        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 1.0, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.5, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.2, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.1, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.05, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.02, 1.0), List.of(1, 2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.01, 1.0), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.005, 1.0), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.002, 1.0), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.001, 1.0), List.of(2));

        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0001, 0.0001, 0.0001, 0.0001), List.of(2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.0001, 0.0001, 0.0001), List.of(2));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.001, 0.001, 0.001), List.of(2, 3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.002, 0.002, 0.002), List.of(3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.005, 0.005, 0.005), List.of(3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.008, 0.008, 0.008), List.of(3));
        testIntersectionsUnderAnnSort(table1M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.01), List.of(3));

        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.0001, 0.0001, 0.0001, 0.0001), List.of(2, 3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.0001, 0.0001, 0.0001), List.of(2, 3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.001, 0.001, 0.001), List.of(3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.002, 0.002, 0.002), List.of(3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.005, 0.005, 0.005), List.of(3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.008, 0.008, 0.008), List.of(3));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.RANGE, List.of(0.01, 0.01, 0.01), List.of(2, 3));
    }

    @Test
    public void optimizeLiteralIntersectionsUnderAnnSort()
    {
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 1.0), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.5), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.2), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.1), List.of(1));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.05), List.of(1, 2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.02), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.01), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.005), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.002), List.of(2));
        testIntersectionsUnderAnnSort(table10M, Expression.Op.EQ, List.of(0.001, 0.001), List.of(2));
    }

    private void testIntersectionsUnderAnnSort(Plan.TableMetrics metrics,
                                               Expression.Op operation,
                                               List<Double> selectivities,
                                               List<Integer> expectedIndexScanCount)
    {
        Plan.Factory factory = new Plan.Factory(KEYSPACE, metrics, new CostEstimator(metrics), IndexHints.NONE);
        List<Plan.KeysIteration> indexScans = new ArrayList<>(selectivities.size());
        RowFilter.Builder rowFilterBuilder = RowFilter.builder(true);
        for (int i = 0; i < selectivities.size(); i++)
        {
            String column = "p" + i;
            Plan.KeysIteration indexScan = factory.indexScan(saiPred(column, operation, operation == Expression.Op.EQ),
                                                                    (long) (selectivities.get(i) * metrics.rows));
            indexScans.add(indexScan);
            rowFilterBuilder.add(filterPred(column, operation == Expression.Op.RANGE ? Operator.LT : Operator.EQ));
        }

        Plan.KeysIteration intersection = factory.intersection(indexScans);
        Plan.KeysIteration sort = factory.sort(intersection, annOrderer);
        Plan.RowsIteration fetch = factory.fetch(sort);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilterBuilder.build(), fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);

        Plan optimizedPlan = origPlan.optimize();
        List<Plan.IndexScan> resultIndexScans = optimizedPlan.nodesOfType(Plan.IndexScan.class);
        assertTrue("original:\n" + origPlan.toStringRecursive(Redaction.REDACT) + "optimized:\n" + optimizedPlan.toStringRecursive(Redaction.REDACT),
                     expectedIndexScanCount.contains(resultIndexScans.size()));
    }

    @Test
    public void testExternalCostEstimator()
    {
        Plan.CostEstimator est1 = Mockito.mock(Plan.CostEstimator.class);
        Mockito.when(est1.estimateAnnSearchCost(Mockito.any(), Mockito.anyInt(), Mockito.anyLong())).thenReturn(1.0);
        Plan.CostEstimator est2 = Mockito.mock(Plan.CostEstimator.class);
        Mockito.when(est2.estimateAnnSearchCost(Mockito.any(), Mockito.anyInt(), Mockito.anyLong())).thenReturn(100.0);

        Plan.Factory factory1 = new Plan.Factory(KEYSPACE, table1M, est1, IndexHints.NONE);
        Plan scan1 = factory1.sort(factory1.everything, annOrderer);

        Plan.Factory factory2 = new Plan.Factory(KEYSPACE, table1M, est2, IndexHints.NONE);
        Plan scan2 = factory2.sort(factory2.everything, annOrderer);

        assertTrue(scan2.fullCost() > scan1.fullCost());
    }

    @Test
    public void testAccessConvolution()
    {
        Plan.Access access = Plan.Access.sequential(100);
        Plan.Access conv = access.scaleDistance(10.0)
                                 .convolute(10, 1.0)
                                 .scaleDistance(5.0)
                                 .convolute(3, 1.0);
        assertEquals(access.totalDistance * 50.0, conv.totalDistance, 0.001);
        assertEquals(3000.0, conv.totalCount, 0.1);
    }

    @Test
    public void testLazyAccessPropagation()
    {
        Plan.KeysIteration indexScan1 = Mockito.mock(Plan.KeysIteration.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(indexScan1.withAccess(Mockito.any())).thenReturn(indexScan1);
        Mockito.when(indexScan1.estimateCost()).thenReturn(new Plan.KeysIterationCost(20,0.0, 0.5));
        Mockito.when(indexScan1.estimateSelectivity()).thenReturn(0.001);

        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.01 * factory.tableMetrics.rows));
        Plan.KeysIteration indexScan3 = factory.indexScan(saiPred3, (long) (0.5 * factory.tableMetrics.rows));
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(indexScan1, indexScan2, indexScan3));
        Plan.RowsIteration fetch = factory.fetch(intersection);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter123, fetch);
        Plan.RowsIteration origPlan = factory.limit(postFilter, 3);
        origPlan.cost();

        Mockito.verify(indexScan1, Mockito.times(1)).withAccess(Mockito.any());
        Mockito.verify(indexScan1, Mockito.times(1)).estimateCost();
    }

    @Test
    public void testPrefixlessAutomatonInitCostOptimization()
    {
        Expression selectiveTag = saiPred("tag", Expression.Op.EQ, true);
        Expression prefixlessLike = saiPred("title", Expression.Op.AUTOMATON, true);
        Mockito.when(prefixlessLike.getPatternOperator()).thenReturn(Operator.LIKE_CONTAINS);
        Mockito.when(prefixlessLike.getAutomatonCommonPrefix()).thenReturn(new byte[0]);

        Expression prefixedAuto = saiPred("title_pref", Expression.Op.AUTOMATON, true);
        Mockito.when(prefixedAuto.getPatternOperator()).thenReturn(Operator.LIKE_MATCHES);
        Mockito.when(prefixedAuto.getAutomatonCommonPrefix()).thenReturn(new byte[]{ 'a', 'b' });

        // Prefixless automaton carries full-dictionary scan init cost, whereas a prefixed automaton does not.
        Plan.KeysIteration prefixlessScan = factory.indexScan(prefixlessLike, (long) (0.05 * table1M.rows));
        Plan.KeysIteration prefixedScan = factory.indexScan(prefixedAuto, (long) (0.05 * table1M.rows));
        assertTrue(prefixlessScan.initCost() > prefixedScan.initCost());

        // Selective sibling (0.05%) + moderate prefixless LIKE (5%) under LIMIT 20 drops the LIKE scan.
        Plan.KeysIteration tagSelective = factory.indexScan(selectiveTag, (long) (0.0005 * table1M.rows));
        Plan.KeysIteration likeModerate = factory.indexScan(prefixlessLike, (long) (0.05 * table1M.rows));
        Plan.RowsIteration selectivePlan = factory.limit(
            factory.recheckFilter(rowFilter12, factory.fetch(factory.intersection(Lists.newArrayList(tagSelective, likeModerate)))),
            20);
        Plan optimizedSelective = selectivePlan.optimize();
        List<Plan.IndexScan> selectiveScans = optimizedSelective.nodesOfType(Plan.IndexScan.class);
        assertEquals(List.of(tagSelective.id), ids(selectiveScans));

        // Broad sibling (20%) + rare prefixless LIKE (0.02%) under LIMIT 20 keeps the LIKE scan.
        Plan.KeysIteration tagBroad = factory.indexScan(selectiveTag, (long) (0.2 * table1M.rows));
        Plan.KeysIteration likeRare = factory.indexScan(prefixlessLike, (long) (0.0002 * table1M.rows));
        Plan.RowsIteration broadPlan = factory.limit(
            factory.recheckFilter(rowFilter12, factory.fetch(factory.intersection(Lists.newArrayList(tagBroad, likeRare)))),
            20);
        Plan optimizedBroad = broadPlan.optimize();
        List<Plan.IndexScan> broadScans = optimizedBroad.nodesOfType(Plan.IndexScan.class);
        assertTrue(ids(broadScans).contains(likeRare.id));
    }

    @Test
    public void testReferencedIndexes()
    {
        Plan.KeysIteration indexScan1 = factory.indexScan(saiPred1, (long) (0.001 * factory.tableMetrics.rows));  // numeric
        Plan.KeysIteration indexScan2 = factory.indexScan(saiPred2, (long) (0.001 * factory.tableMetrics.rows));  // numeric
        Plan.KeysIteration indexScan3 = factory.indexScan(saiPred4, (long) (0.5 * factory.tableMetrics.rows));    // literal
        Plan.KeysIteration sort = factory.sort(indexScan1, annOrderer); // will generate ordered scan
        Plan.KeysIteration intersection = factory.intersection(Lists.newArrayList(sort, indexScan2, indexScan3));
        Plan.RowsIteration fetch = factory.fetch(intersection);
        Plan.RowsIteration postFilter = factory.recheckFilter(rowFilter123, fetch);
        Plan.RowsIteration plan = factory.limit(postFilter, 3);

        assertEquals(0, factory.everything.referencedIndexCount());
        assertEquals(0, factory.nothing.referencedIndexCount());
        assertEquals(1, indexScan1.referencedIndexCount());
        assertEquals(1, indexScan2.referencedIndexCount());
        assertEquals(1, indexScan3.referencedIndexCount());
        assertEquals(1, sort.referencedIndexCount());
        assertEquals(3, intersection.referencedIndexCount());
        assertEquals(3, plan.referencedIndexCount());
    }

    @Test
    public void testFormatJAFilteredOrderByPlan()
    {
        Plan.TableMetrics table8M = new Plan.TableMetrics(8_000_000, 10, 500, 1);

        IndexContext context = Mockito.mock(IndexContext.class);
        Mockito.when(context.version()).thenReturn(Version.JA);
        Mockito.when(context.getIndexName()).thenReturn("order_idx");
        Orderer orderer = Mockito.mock(Orderer.class, Mockito.withSettings().useConstructor(context, Operator.ORDER_BY_DESC, null, null));
        Mockito.when(orderer.getIndexName()).thenReturn("order_idx");
        Mockito.when(orderer.isLiteral()).thenReturn(false);

        Plan.Factory jaFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 1, 1), IndexHints.NONE);
        Plan.Factory gaFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1), IndexHints.NONE);

        // With a 1% filter on 8M rows and LIMIT 100, all-JA SSTables prefer filtered orderResultsBy (KeysSort),
        // while all-GA SSTables keep sort-then-filter because GA reads a cell per matching row.
        Plan.KeysIteration jaOnePercent = jaFactory.indexScan(saiPred1, 80_000);
        Plan jaOptimized = jaFactory.limit(jaFactory.recheckFilter(rowFilter1, jaFactory.fetch(jaFactory.sort(jaOnePercent, orderer))), 100).optimize();
        assertTrue(jaOptimized.contains(p -> p instanceof Plan.KeysSort));

        Plan.KeysIteration gaOnePercent = gaFactory.indexScan(saiPred1, 80_000);
        Plan gaOptimized = gaFactory.limit(gaFactory.recheckFilter(rowFilter1, gaFactory.fetch(gaFactory.sort(gaOnePercent, orderer))), 100).optimize();
        assertFalse(gaOptimized.contains(p -> p instanceof Plan.KeysSort));

        // With mixed GA and JA SSTables (1 JA, 1 GA), the GA SSTable still pays cell reads so sort-then-filter wins.
        Plan.TableMetrics mixedTable = new Plan.TableMetrics(8_000_000, 10, 500, 2);
        Plan.Factory mixedFactory = new Plan.Factory(KEYSPACE, mixedTable, new CostEstimator(mixedTable, 1, 2), IndexHints.NONE);
        Plan.KeysIteration mixedOnePercent = mixedFactory.indexScan(saiPred1, 80_000);
        Plan mixedOptimized = mixedFactory.limit(mixedFactory.recheckFilter(rowFilter1, mixedFactory.fetch(mixedFactory.sort(mixedOnePercent, orderer))), 100).optimize();
        assertFalse(mixedOptimized.contains(p -> p instanceof Plan.KeysSort));

        // When a range query touches 1 JA SSTable out of 100 live table SSTables, the JA fraction is computed from
        // the ordering view's SSTables (1/1) rather than all live table SSTables (1/100).
        Plan.TableMetrics manyLiveSSTables = new Plan.TableMetrics(8_000_000, 10, 500, 100);
        Plan.Factory rangeJaFactory = new Plan.Factory(KEYSPACE, manyLiveSSTables, new CostEstimator(manyLiveSSTables, 1, 1), IndexHints.NONE);
        Plan.KeysIteration rangeOnePercent = rangeJaFactory.indexScan(saiPred1, 80_000);
        Plan rangeOptimized = rangeJaFactory.limit(rangeJaFactory.recheckFilter(rowFilter1, rangeJaFactory.fetch(rangeJaFactory.sort(rangeOnePercent, orderer))), 100).optimize();
        assertTrue(rangeOptimized.contains(p -> p instanceof Plan.KeysSort));

        // With a small limit relative to the candidate set, sort-then-filter stays cheaper than mapping 80k keys.
        Plan jaSmallLimit = jaFactory.limit(jaFactory.recheckFilter(rowFilter1, jaFactory.fetch(jaFactory.sort(jaOnePercent, orderer))), 10).optimize();
        assertFalse(jaSmallLimit.contains(p -> p instanceof Plan.KeysSort));

        // With a 50% filter on 8M rows and LIMIT 100, sort-then-filter stays cheaper even on format JA.
        Plan.KeysIteration jaFiftyPercent = jaFactory.indexScan(saiPred1, 4_000_000);
        Plan jaFiftyOptimized = jaFactory.limit(jaFactory.recheckFilter(rowFilter1, jaFactory.fetch(jaFactory.sort(jaFiftyPercent, orderer))), 100).optimize();
        assertFalse(jaFiftyOptimized.contains(p -> p instanceof Plan.KeysSort));

        // When candidate count crosses maxFilterThenSortKeys, KeysSort is not chosen even if its walk looks cheaper.
        int cap = 32_768;
        Plan.Factory cappedFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 1, 1, cap), IndexHints.NONE);
        Plan belowCap = cappedFactory.limit(cappedFactory.recheckFilter(rowFilter1,
                                            cappedFactory.fetch(cappedFactory.sort(cappedFactory.indexScan(saiPred1, cap), orderer))), 100).optimize();
        assertTrue(belowCap.contains(p -> p instanceof Plan.KeysSort));

        Plan aboveCap = cappedFactory.limit(cappedFactory.recheckFilter(rowFilter1,
                                            cappedFactory.fetch(cappedFactory.sort(cappedFactory.indexScan(saiPred1, cap + 1), orderer))), 100).optimize();
        assertFalse(aboveCap.contains(p -> p instanceof Plan.KeysSort));

        // Multi-leaf intersections whose combined estimate still exceeds maxFilterThenSortKeys also switch to Order.
        Plan.KeysIteration overCapIntersection = cappedFactory.intersection(Lists.newArrayList(cappedFactory.indexScan(saiPred1, 800_000),
                                                                                               cappedFactory.indexScan(saiPred2, 800_000)));
        Plan aboveCapIntersection = cappedFactory.limit(cappedFactory.recheckFilter(rowFilter12,
                                                        cappedFactory.fetch(cappedFactory.sort(overCapIntersection, orderer))), 100).optimize();
        assertFalse(aboveCapIntersection.contains(p -> p instanceof Plan.KeysSort));

        // Replacing an over-cap 3-leaf intersection preserves a RANGE restriction on the ordering column itself.
        Expression orderRangePred = saiPred("order", Expression.Op.RANGE, false);
        Plan.Factory tightCapFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 1, 1, 5_000), IndexHints.NONE);
        Plan.KeysIteration overCapWithOrderRange = tightCapFactory.intersection(Lists.newArrayList(tightCapFactory.indexScan(orderRangePred, 800_000),
                                                                                                   tightCapFactory.indexScan(saiPred1, 800_000),
                                                                                                   tightCapFactory.indexScan(saiPred2, 800_000)));
        Plan orderRangeOptimized = tightCapFactory.limit(tightCapFactory.recheckFilter(rowFilter123,
                                                         tightCapFactory.fetch(tightCapFactory.sort(overCapWithOrderRange, orderer))), 100).optimize();
        assertFalse(orderRangeOptimized.contains(p -> p instanceof Plan.KeysSort));
        Plan.IndexScan orderScan = orderRangeOptimized.firstNodeOfType(Plan.IndexScan.class);
        assertNotNull(orderScan);
        assertEquals(orderRangePred, orderScan.predicate);

        // When a 3-leaf intersection is under cap (8,000 <= 32,768) during optimize() and limitIntersectedClauses(2)
        // widens it above cap (80,000 > 32,768), replaceOverCapKeysSort() replaces KeysSort with an ordered scan.
        Plan.KeysIteration threeLeafUnderCap = cappedFactory.intersection(Lists.newArrayList(cappedFactory.indexScan(saiPred1, 800_000),
                                                                                             cappedFactory.indexScan(saiPred2, 800_000),
                                                                                             cappedFactory.indexScan(saiPred3, 800_000)));
        Plan.RowsIteration optUnderCap = cappedFactory.limit(cappedFactory.recheckFilter(rowFilter123,
                                                             cappedFactory.fetch(cappedFactory.sort(threeLeafUnderCap, orderer))), 100).optimize();
        assertTrue(optUnderCap.contains(p -> p instanceof Plan.KeysSort));
        Plan.RowsIteration trimmedOverCap = optUnderCap.limitIntersectedClauses(2).replaceOverCapKeysSort();
        assertFalse(trimmedOverCap.contains(p -> p instanceof Plan.KeysSort));

        // Forced KeysSort above the cap keeps a finite cost so metrics rounding cannot overflow Long.MAX_VALUE.
        Plan forcedOverCap = cappedFactory.limit(cappedFactory.recheckFilter(rowFilter1,
                                                 cappedFactory.fetch(cappedFactory.sortForced(cappedFactory.indexScan(saiPred1, 4_000_000), orderer))), 100);
        assertTrue(Double.isFinite(forcedOverCap.fullCost()));
        assertTrue(Math.round(forcedOverCap.fullCost()) < Long.MAX_VALUE);

        // Exact-cap floating-point selectivity round-trip (32002 / 8_000_000.0 * 8_000_000 > 32002.0) is not rejected.
        int roundingCap = 32_002;
        Plan.Factory roundingFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 1, 1, roundingCap), IndexHints.NONE);
        Plan exactRoundingCap = roundingFactory.limit(roundingFactory.recheckFilter(rowFilter1,
                                                      roundingFactory.fetch(roundingFactory.sort(roundingFactory.indexScan(saiPred1, roundingCap), orderer))), 100).optimize();
        assertTrue(exactRoundingCap.contains(p -> p instanceof Plan.KeysSort));

        // Integer.MAX_VALUE means uncapped even when the estimated candidate count exceeds Integer.MAX_VALUE.
        Plan.TableMetrics tableHuge = new Plan.TableMetrics(10_000_000_000_000_000L, 10, 500, 1);
        Plan.Factory uncappedFactory = new Plan.Factory(KEYSPACE, tableHuge, new CostEstimator(tableHuge, 1, 1, Integer.MAX_VALUE), IndexHints.NONE);
        Plan aboveIntMax = uncappedFactory.limit(uncappedFactory.recheckFilter(rowFilter1,
                                                 uncappedFactory.fetch(uncappedFactory.sort(uncappedFactory.indexScan(saiPred1, 2_500_000_000L), orderer))), 100).optimize();
        assertTrue(aboveIntMax.contains(p -> p instanceof Plan.KeysSort));
    }

    private static Orderer bm25Orderer(String indexName, int termCount, int minimumShouldMatch)
    {
        List<ByteBuffer> terms = new ArrayList<>(termCount);
        for (int i = 0; i < termCount; i++)
            terms.add(ByteBuffer.wrap(new byte[]{ (byte) ('a' + i) }));
        Orderer orderer = Mockito.mock(Orderer.class);
        Mockito.when(orderer.isBM25()).thenReturn(true);
        Mockito.when(orderer.getIndexName()).thenReturn(indexName);
        Mockito.when(orderer.getQueryTerms()).thenReturn(terms);
        Mockito.when(orderer.queryTermCount()).thenReturn(termCount);
        Mockito.when(orderer.isDisjunctiveBM25()).thenReturn(minimumShouldMatch < termCount);
        Mockito.when(orderer.toString(Redaction.REDACT)).thenReturn("ORDER BY body BM25 OF ?");
        Mockito.when(orderer.toString(Redaction.NONE)).thenReturn("ORDER BY body BM25 OF 'terms'");
        return orderer;
    }

    @Test
    public void testFormatJABm25FilteredPlan()
    {
        Plan.TableMetrics table8M = new Plan.TableMetrics(8_000_000, 10, 500, 1);
        Orderer orOrderer = bm25Orderer("body_idx", 3, 1);
        Orderer andOrderer = bm25Orderer("body_idx", 3, 3);
        int cap = 32_768;

        // Selective filter (0.01% = 800 rows) + disjunctive BM25 picks filter-then-sort for both broad and rare BM25 terms.
        for (double bm25Sel : new double[]{ 0.5, 0.01, 0.0001 })
        {
            Plan.Factory f = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1, cap, 1, bm25Sel, 1.0), IndexHints.NONE);
            Plan.KeysIteration selective = f.indexScan(saiPred1, 800);
            Plan opt = f.limit(f.recheckFilter(rowFilter1, f.fetch(f.sort(selective, orOrderer))), 30).optimize();
            assertTrue("Expected KeysSort for selective filter with bm25Sel=" + bm25Sel, opt.contains(p -> p instanceof Plan.KeysSort));
        }

        // Broad filter (10% = 800,000 rows) + disjunctive BM25 picks Bm25IndexScan.
        Plan.Factory broadFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1, cap, 1, 0.5, 1.0), IndexHints.NONE);
        Plan broadOpt = broadFactory.limit(broadFactory.recheckFilter(rowFilter1,
                                           broadFactory.fetch(broadFactory.sort(broadFactory.indexScan(saiPred1, 800_000), orOrderer))), 30).optimize();
        assertTrue(broadOpt.contains(p -> p instanceof Plan.Bm25IndexScan));
        assertFalse(broadOpt.contains(p -> p instanceof Plan.KeysSort));

        // Cap boundary enforcement for BM25 KeysSort even when KeysSort cost is lower than Bm25IndexScan.
        Plan belowCap = broadFactory.limit(broadFactory.recheckFilter(rowFilter1,
                                           broadFactory.fetch(broadFactory.sort(broadFactory.indexScan(saiPred1, cap), orOrderer))), 30).optimize();
        assertTrue(belowCap.contains(p -> p instanceof Plan.KeysSort));

        Plan aboveCap = broadFactory.limit(broadFactory.recheckFilter(rowFilter1,
                                           broadFactory.fetch(broadFactory.sort(broadFactory.indexScan(saiPred1, cap + 1), orOrderer))), 30).optimize();
        assertTrue(aboveCap.contains(p -> p instanceof Plan.Bm25IndexScan));
        assertFalse(aboveCap.contains(p -> p instanceof Plan.KeysSort));

        // Multi-leaf intersection above cap switches to Bm25IndexScan.
        Plan.KeysIteration overCapInter = broadFactory.intersection(Lists.newArrayList(broadFactory.indexScan(saiPred1, 800_000),
                                                                                       broadFactory.indexScan(saiPred2, 800_000)));
        Plan aboveCapInter = broadFactory.limit(broadFactory.recheckFilter(rowFilter12,
                                                broadFactory.fetch(broadFactory.sort(overCapInter, orOrderer))), 30).optimize();
        assertTrue(aboveCapInter.contains(p -> p instanceof Plan.Bm25IndexScan));

        // 3-leaf intersection under cap widened above cap by limitIntersectedClauses switches via replaceOverCapKeysSort.
        Plan.KeysIteration threeLeafUnderCap = broadFactory.intersection(Lists.newArrayList(broadFactory.indexScan(saiPred1, 800_000),
                                                                                            broadFactory.indexScan(saiPred2, 800_000),
                                                                                            broadFactory.indexScan(saiPred3, 800_000)));
        Plan.RowsIteration optUnderCap = broadFactory.limit(broadFactory.recheckFilter(rowFilter123,
                                                            broadFactory.fetch(broadFactory.sort(threeLeafUnderCap, orOrderer))), 30).optimize();
        assertTrue(optUnderCap.contains(p -> p instanceof Plan.KeysSort));
        Plan.RowsIteration trimmedOverCap = optUnderCap.limitIntersectedClauses(2).replaceOverCapKeysSort();
        assertTrue(trimmedOverCap.contains(p -> p instanceof Plan.Bm25IndexScan));
        assertFalse(trimmedOverCap.contains(p -> p instanceof Plan.KeysSort));

        // Multi-term conjunctive BM25 with a broad filter and moderate terms picks Bm25IndexScan directly instead of
        // remaining in a 4-way intersection under cap.
        Plan.Factory conjFactory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1, cap, 1, 0.008, 1.0), IndexHints.NONE);
        Expression term1 = saiPred("body_t1", Expression.Op.MATCH, true);
        Expression term2 = saiPred("body_t2", Expression.Op.MATCH, true);
        Expression term3 = saiPred("body_t3", Expression.Op.MATCH, true);
        Mockito.when(term1.getIndexName()).thenReturn("body_idx");
        Mockito.when(term2.getIndexName()).thenReturn("body_idx");
        Mockito.when(term3.getIndexName()).thenReturn("body_idx");
        term1.lower = new Expression.Bound(andOrderer.getQueryTerms().get(0), UTF8Type.instance, true);
        term2.lower = new Expression.Bound(andOrderer.getQueryTerms().get(1), UTF8Type.instance, true);
        term3.lower = new Expression.Bound(andOrderer.getQueryTerms().get(2), UTF8Type.instance, true);
        Plan.KeysIteration conjInter = conjFactory.intersection(Lists.newArrayList(conjFactory.indexScan(saiPred1, 800_000),
                                                                                   conjFactory.indexScan(term1, 1_600_000),
                                                                                   conjFactory.indexScan(term2, 1_600_000),
                                                                                   conjFactory.indexScan(term3, 1_600_000)));
        Plan conjOpt = conjFactory.limit(conjFactory.recheckFilter(rowFilter1,
                                         conjFactory.fetch(conjFactory.sort(conjInter, andOrderer))), 30).optimize();
        assertTrue(conjOpt.contains(p -> p instanceof Plan.Bm25IndexScan));

        // Narrow token-range query (5% of SSTable, 400k rows in range, 5% tag = 20k in-range keys) prices
        // Bm25IndexScan with out-of-range discards and prefers KeysSort when in-range candidates stay under cap.
        Plan.TableMetrics rangeTable = new Plan.TableMetrics(400_000, 10, 500, 1);
        Plan.Factory rangeFactory = new Plan.Factory(KEYSPACE, rangeTable, new CostEstimator(rangeTable, 0, 1, cap, 1, 0.5, 0.05), IndexHints.NONE);
        Plan rangeOpt = rangeFactory.limit(rangeFactory.recheckFilter(rowFilter1,
                                           rangeFactory.fetch(rangeFactory.sort(rangeFactory.indexScan(saiPred1, 20_000), orOrderer))), 30).optimize();
        assertTrue(rangeOpt.contains(p -> p instanceof Plan.KeysSort));

        // Disjunctive BM25 with a non-query term predicate on the same body index keeps Filter.targetSelectivity <= bm25Selectivity
        // so Bm25IndexScan does not scale access below 1.0 or collapse softLimit.
        Plan.Factory rareBm25Factory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1, cap, 1, 0.001, 1.0), IndexHints.NONE);
        Expression bodyOther = saiPred("body_other", Expression.Op.MATCH, true);
        Mockito.when(bodyOther.getIndexName()).thenReturn("body_idx");
        bodyOther.lower = new Expression.Bound(UTF8Type.instance.decompose("other_word"), UTF8Type.instance, true);
        Plan.KeysIteration otherInter = rareBm25Factory.intersection(Lists.newArrayList(rareBm25Factory.indexScan(bodyOther, 4_000_000),
                                                                                        rareBm25Factory.indexScan(saiPred1, 4_000_000)));
        Plan.KeysIteration otherSort = rareBm25Factory.sort(otherInter, orOrderer);
        assertEquals(0.00025, otherSort.selectivity(), 1e-9);
        Plan otherOpt = rareBm25Factory.limit(rareBm25Factory.recheckFilter(rowFilter1, rareBm25Factory.fetch(otherSort)), 30).optimize();
        Plan.Bm25IndexScan otherScan = otherOpt.firstNodeOfType(Plan.Bm25IndexScan.class);
        assertNotNull(otherScan);
        assertEquals(120.0, otherScan.expectedKeys(), 0.01);

        // Union combining a BM25 query term with a broader non-BM25 term clamps disjunctive KeysSort selectivity to bm25Selectivity.
        Expression bodyQueryTerm = saiPred("body_a", Expression.Op.MATCH, true);
        Mockito.when(bodyQueryTerm.getIndexName()).thenReturn("body_idx");
        bodyQueryTerm.lower = new Expression.Bound(ByteBuffer.wrap(new byte[]{ 'a' }), UTF8Type.instance, true);
        Plan.KeysIteration mixedUnion = rareBm25Factory.union(Lists.newArrayList(rareBm25Factory.indexScan(bodyQueryTerm, 4_000),
                                                                                 rareBm25Factory.indexScan(bodyOther, 4_000_000)));
        Plan.KeysIteration mixedSort = rareBm25Factory.sort(mixedUnion, orOrderer);
        assertTrue(mixedSort.selectivity() <= 0.001);
        Plan mixedOpt = rareBm25Factory.limit(rareBm25Factory.recheckFilter(rowFilter1, rareBm25Factory.fetch(mixedSort)), 30).optimize();
        Plan.Bm25IndexScan mixedScan = mixedOpt.firstNodeOfType(Plan.Bm25IndexScan.class);
        assertNotNull(mixedScan);
        assertTrue(mixedScan.expectedKeys() >= 30.0);

        // Empty filter source stays on KeysSort without charging BM25 index open cost, while zero-selectivity BM25
        // short-circuits on Bm25IndexScan with a finite cost.
        Plan.KeysIteration emptyScan = broadFactory.indexScan(saiPred1, 0);
        Plan.KeysIteration emptySort = broadFactory.sort(emptyScan, orOrderer);
        assertEquals(emptyScan.fullCost(), emptySort.fullCost(), 1e-9);
        Plan emptyFilter = broadFactory.limit(broadFactory.recheckFilter(rowFilter1, broadFactory.fetch(emptySort)), 30).optimize();
        assertTrue(emptyFilter.contains(p -> p instanceof Plan.KeysSort));

        Plan.Factory zeroBm25Factory = new Plan.Factory(KEYSPACE, table8M, new CostEstimator(table8M, 0, 1, cap, 1, 0.0, 1.0), IndexHints.NONE);
        Plan zeroBm25 = zeroBm25Factory.limit(zeroBm25Factory.recheckFilter(rowFilter1,
                                              zeroBm25Factory.fetch(zeroBm25Factory.sort(zeroBm25Factory.indexScan(saiPred1, 100), orOrderer))), 30).optimize();
        assertTrue(zeroBm25.contains(p -> p instanceof Plan.Bm25IndexScan));
        assertTrue(Double.isFinite(zeroBm25.fullCost()));
    }

    @Test
    public void testLiteralIndexScanAccessAndConjunctiveBm25Selectivity()
    {
        // Ordered LiteralIndexScan applies pushed-down Limit/Filter access instead of keeping default full-table access.
        Plan.TableMetrics table1M = new Plan.TableMetrics(1_000_000, 10, 500, 13);
        Orderer literalOrderer = Mockito.mock(Orderer.class);
        Mockito.when(literalOrderer.isLiteral()).thenReturn(true);
        Mockito.when(literalOrderer.getIndexName()).thenReturn("title_idx");
        Mockito.when(literalOrderer.toString(Redaction.REDACT)).thenReturn("ORDER BY title ASC");
        Mockito.when(literalOrderer.toString(Redaction.NONE)).thenReturn("ORDER BY title ASC");

        Plan.Factory litFactory = new Plan.Factory(KEYSPACE, table1M, new CostEstimator(table1M, 13, 13, 32_768), IndexHints.NONE);
        Plan.RowsIteration litPlan = litFactory.limit(
            litFactory.recheckFilter(rowFilter1,
                                     litFactory.fetch(litFactory.sort(litFactory.indexScan(saiPred4, 100_000), literalOrderer))),
            10).optimize();
        Plan.LiteralIndexScan orderedLitScan = litPlan.firstNodeOfType(Plan.LiteralIndexScan.class);
        assertNotNull(orderedLitScan);
        assertEquals(100.0, orderedLitScan.expectedKeys(), 0.01);
        assertEquals(100.0 * SAI_KEY_COST, orderedLitScan.iterCost(), 0.01);

        // An incomplete literal ordering index keeps KeysSort during leaf removal instead of collapsing to LiteralIndexScan.
        Plan.Factory incompleteLitFactory = new Plan.Factory(KEYSPACE, table1M,
                                                             new CostEstimator(table1M, 13, 13, 200_000, 0, 1.0, 1.0, false),
                                                             IndexHints.NONE);
        Plan.RowsIteration incompleteLitPlan = incompleteLitFactory.limit(
            incompleteLitFactory.recheckFilter(rowFilter1,
                                               incompleteLitFactory.fetch(incompleteLitFactory.sort(incompleteLitFactory.indexScan(saiPred4, 100_000), literalOrderer))),
            10).optimize();
        assertTrue(incompleteLitPlan.contains(p -> p instanceof Plan.KeysSort));
        assertEquals(0, incompleteLitPlan.nodesOfType(Plan.LiteralIndexScan.class).stream().filter(s -> s.ordering() != null).count());

        // Intersected LiteralIndexScan propagates skip distance and forceSkip cost across multiple SSTables.
        Expression litA = saiPred("tag_a", Expression.Op.EQ, true);
        Expression litB = saiPred("tag_b", Expression.Op.EQ, true);
        Plan.KeysIteration inter = litFactory.intersection(Lists.newArrayList(litFactory.indexScan(litA, 100_000),
                                                                              litFactory.indexScan(litB, 200_000)));
        List<Plan> children = inter.subplans();
        Plan.LiteralIndexScan second = (Plan.LiteralIndexScan) children.get(1);
        assertTrue(second.access.meanDistance() > 1.0);
        assertTrue(second.costPerKey() > SAI_KEY_COST);
        assertNotEquals(Plan.Access.sequential(100), Plan.Access.sequential(100).forceSkip());

        // Memtable-only tables (sstables == 0) still pay non-zero skip cost so 99.8% common clauses are pruned.
        Plan.TableMetrics memtable1k = new Plan.TableMetrics(1_000, 3, 64, 0);
        Plan.Factory memFactory = new Plan.Factory(KEYSPACE, memtable1k, new CostEstimator(memtable1k), IndexHints.NONE);
        Plan.KeysIteration memInter = memFactory.intersection(Lists.newArrayList(memFactory.indexScan(litA, 2),
                                                                                 memFactory.indexScan(litB, 998)));
        Plan.LiteralIndexScan memSecond = (Plan.LiteralIndexScan) memInter.subplans().get(1);
        assertTrue(memSecond.costPerKey() > SAI_KEY_COST);
        Plan.RowsIteration memOpt = memFactory.recheckFilter(rowFilter12, memFactory.fetch(memInter)).optimize();
        assertEquals(1, memOpt.nodesOfType(Plan.IndexScan.class).size());

        // Conjunctive BM25 KeysSort preserves BM25 selectivity whether term leaves are present, partially dropped, or absent.
        Plan.TableMetrics table520k = new Plan.TableMetrics(520_000, 10, 300, 13);
        Orderer andOrderer = bm25Orderer("body_idx", 2, 2);
        Plan.Factory bm25Factory = new Plan.Factory(KEYSPACE, table520k, new CostEstimator(table520k, 0, 13, 65_536, 13, 0.05, 1.0), IndexHints.NONE);
        Expression termA = saiPred("body_a", Expression.Op.MATCH, true);
        Expression termB = saiPred("body_b", Expression.Op.MATCH, true);
        Mockito.when(termA.getIndexName()).thenReturn("body_idx");
        Mockito.when(termB.getIndexName()).thenReturn("body_idx");
        termA.lower = new Expression.Bound(andOrderer.getQueryTerms().get(0), UTF8Type.instance, true);
        termB.lower = new Expression.Bound(andOrderer.getQueryTerms().get(1), UTF8Type.instance, true);

        Plan.KeysIteration termAScan = bm25Factory.indexScan(termA, 104_000);
        Plan.KeysIteration termBScan = bm25Factory.indexScan(termB, 130_000);
        Plan.KeysIteration whereOnly = bm25Factory.indexScan(litA, 52_000);
        Plan.KeysIteration withOneTerm = bm25Factory.intersection(Lists.newArrayList(whereOnly, termAScan));
        Plan.KeysIteration withBothTerms = bm25Factory.intersection(Lists.newArrayList(whereOnly, termAScan, termBScan));

        Plan.KeysIteration sortWhereOnly = bm25Factory.sort(whereOnly, andOrderer);
        Plan.KeysIteration sortWithOne = bm25Factory.sort(withOneTerm, andOrderer);
        Plan.KeysIteration sortWithBoth = bm25Factory.sort(withBothTerms, andOrderer);
        assertEquals(0.005, sortWhereOnly.selectivity(), 1e-9);
        assertEquals(0.005, sortWithOne.selectivity(), 1e-9);
        assertEquals(0.005, sortWithBoth.selectivity(), 1e-9);

        // Removing conjunctive BM25 term leaves below a recheck filter does not inflate Fetch rows beyond LIMIT.
        Plan.RowsIteration limitedWithBoth = bm25Factory.limit(bm25Factory.recheckFilter(rowFilter1, bm25Factory.fetch(sortWithBoth)), 1000);
        Plan.RowsIteration limitedAfterRemovals = (Plan.RowsIteration) limitedWithBoth.removeRestriction(termAScan.id)
                                                                                      .removeRestriction(termBScan.id);
        assertEquals(1000.0, limitedAfterRemovals.estimatedRowsToFetch(), 0.01);

        // Nested Union containing a bare BM25 query term does not double-count that term.
        Plan.KeysIteration unionWithTerm = bm25Factory.union(Lists.newArrayList(bm25Factory.indexScan(termA, 104_000),
                                                                                bm25Factory.indexScan(litB, 26_000)));
        Plan.KeysIteration interWithUnion = bm25Factory.intersection(Lists.newArrayList(whereOnly, unionWithTerm));
        assertEquals(0.005, bm25Factory.sort(interWithUnion, andOrderer).selectivity(), 1e-9);

        // Nested Union of an Intersection containing a query term preserves exact conditional selectivity.
        Plan.KeysIteration interTermAndFilter = bm25Factory.intersection(Lists.newArrayList(bm25Factory.indexScan(termA, 104_000),
                                                                                            bm25Factory.indexScan(litB, 26_000)));
        Plan.KeysIteration unionOfInter = bm25Factory.union(Lists.newArrayList(interTermAndFilter, bm25Factory.indexScan(litA, 52_000)));
        double expectedUnionGivenBm25 = 1.0 - (1.0 - 0.05) * (1.0 - 0.10);
        assertEquals(expectedUnionGivenBm25 * 0.05, bm25Factory.sort(unionOfInter, andOrderer).selectivity(), 1e-9);

        // Phrase predicates beginning with a BM25 query term are not treated as bare query-term scans or collapsed into Bm25IndexScan.
        Orderer singleTermOrderer = bm25Orderer("body_idx", 1, 1);
        Expression phraseExpr = saiPred("body_phrase", Expression.Op.MATCH, true);
        Mockito.when(phraseExpr.getIndexName()).thenReturn("body_idx");
        Mockito.when(phraseExpr.phrase()).thenReturn(Mockito.mock(PhraseQuery.class));
        phraseExpr.lower = new Expression.Bound(singleTermOrderer.getQueryTerms().get(0), UTF8Type.instance, true);
        Plan.KeysIteration phraseSort = bm25Factory.sort(bm25Factory.indexScan(phraseExpr, 5_200), singleTermOrderer);
        assertTrue(phraseSort instanceof Plan.KeysSort);
        assertEquals(0.01 * 0.05, phraseSort.selectivity(), 1e-9);

        // Same-index non-query filter does not collapse into Bm25IndexScan, while an identical single-term scan does.
        Expression bodyOther = saiPred("body_other", Expression.Op.MATCH, true);
        Mockito.when(bodyOther.getIndexName()).thenReturn("body_idx");
        bodyOther.lower = new Expression.Bound(UTF8Type.instance.decompose("other_term"), UTF8Type.instance, true);
        Plan.KeysIteration sameIndexOtherSort = bm25Factory.sort(bm25Factory.indexScan(bodyOther, 5_200), singleTermOrderer);
        assertTrue(sameIndexOtherSort instanceof Plan.KeysSort);
        Plan.KeysIteration sameIndexMatchSort = bm25Factory.sort(bm25Factory.indexScan(termA, 104_000), singleTermOrderer);
        assertTrue(sameIndexMatchSort instanceof Plan.Bm25IndexScan);

        // Flushed pre-JA BM25 (jaTables == 0, total > 0) and single-partition / NONE counts (0, 0) keep legacy selectivity.
        Plan.TableMetrics table100k = new Plan.TableMetrics(100_000, 10, 300, 1);
        Plan.Factory preJaFactory = new Plan.Factory(KEYSPACE, table100k, new CostEstimator(table100k, 0, 1, 65_536, 0, 0.2, 1.0), IndexHints.NONE);
        Plan.KeysIteration preJaSource = preJaFactory.indexScan(litA, 1_000);
        Plan.KeysIteration preJaSort = preJaFactory.sort(preJaSource, andOrderer);
        assertEquals(preJaSource.selectivity(), preJaSort.selectivity(), 1e-9);
        Plan.RowsIteration preJaOpt = preJaFactory.limit(preJaFactory.recheckFilter(rowFilter1, preJaFactory.fetch(preJaSort)), 10).optimize();
        assertTrue(preJaOpt.contains(p -> p instanceof Plan.KeysSort));
        assertFalse(preJaOpt.contains(p -> p instanceof Plan.Bm25IndexScan));

        Plan.Factory singleKeyPreJaFactory = new Plan.Factory(KEYSPACE, table100k, new CostEstimator(table100k, 0, 0, 65_536, 0, 0.2, 1.0), IndexHints.NONE);
        Plan.KeysIteration singleKeySource = singleKeyPreJaFactory.indexScan(litA, 1_000);
        assertEquals(singleKeySource.selectivity(), singleKeyPreJaFactory.sort(singleKeySource, andOrderer).selectivity(), 1e-9);

        // Stripping an intersection clause after optimization re-checks Bm25IndexScan when the widened KeysSort becomes costlier.
        Plan.TableMetrics table200k = new Plan.TableMetrics(200_000, 10, 300, 8);
        Plan.Factory stripFactory = new Plan.Factory(KEYSPACE, table200k, new CostEstimator(table200k, 0, 8, 100_000, 8, 0.5, 1.0), IndexHints.NONE);
        Expression eq1 = saiPred("eq1", Expression.Op.EQ, false);
        Expression eq2 = saiPred("eq2", Expression.Op.EQ, false);
        Expression eq3 = saiPred("eq3", Expression.Op.EQ, false);
        Plan.KeysIteration threeLeaf = stripFactory.intersection(Lists.newArrayList(stripFactory.indexScan(eq1, 100_000),
                                                                                    stripFactory.indexScan(eq2, 100_000),
                                                                                    stripFactory.indexScan(eq3, 100_000)));
        Plan.RowsIteration threeLeafPlan = stripFactory.limit(stripFactory.recheckFilter(rowFilter123, stripFactory.fetch(stripFactory.sort(threeLeaf, andOrderer))), 6000);
        Plan.RowsIteration optimized = threeLeafPlan.optimize();
        assertTrue(optimized.contains(p -> p instanceof Plan.KeysSort));
        Plan.RowsIteration stripped = optimized.limitIntersectedClauses(2).preferCheaperFormatJABm25Scan();
        assertTrue(stripped.contains(p -> p instanceof Plan.Bm25IndexScan));
        assertFalse(stripped.contains(p -> p instanceof Plan.KeysSort));
    }

    private List<Integer> ids(List<? extends Plan> subplans)
    {
        return subplans.stream().map(p -> p.id).collect(Collectors.toList());
    }

    static class CostEstimator implements Plan.CostEstimator
    {
        final Plan.TableMetrics metrics;
        final OrderedSSTables v10FilteredOrderSSTables;
        final OrderedSSTables v10Bm25SSTables;
        final int maxFilterThenSortKeys;
        final double bm25Selectivity;
        final double queryRangeFraction;
        final boolean completeOrderIndex;

        @Override
        public int mergedKeySources(Expression predicate, Plan.DataScope scope)
        {
            return v10FilteredOrderSSTables.total;
        }

        CostEstimator(Plan.TableMetrics metrics)
        {
            this(metrics, 0, metrics.sstables, Integer.MAX_VALUE);
        }

        CostEstimator(Plan.TableMetrics metrics, int v10Filtered, int totalOrderingSSTables)
        {
            this(metrics, v10Filtered, totalOrderingSSTables, Integer.MAX_VALUE);
        }

        CostEstimator(Plan.TableMetrics metrics, int v10Filtered, int totalOrderingSSTables, int maxFilterThenSortKeys)
        {
            this(metrics, v10Filtered, totalOrderingSSTables, maxFilterThenSortKeys, 0, 1.0, 1.0);
        }

        CostEstimator(Plan.TableMetrics metrics,
                      int v10Filtered,
                      int totalOrderingSSTables,
                      int maxFilterThenSortKeys,
                      int v10Bm25Tables,
                      double bm25Selectivity,
                      double queryRangeFraction)
        {
            this(metrics, v10Filtered, totalOrderingSSTables, maxFilterThenSortKeys, v10Bm25Tables, bm25Selectivity, queryRangeFraction, true);
        }

        CostEstimator(Plan.TableMetrics metrics,
                      int v10Filtered,
                      int totalOrderingSSTables,
                      int maxFilterThenSortKeys,
                      int v10Bm25Tables,
                      double bm25Selectivity,
                      double queryRangeFraction,
                      boolean completeOrderIndex)
        {
            this.metrics = metrics;
            this.v10FilteredOrderSSTables = new OrderedSSTables(v10Filtered, totalOrderingSSTables);
            this.v10Bm25SSTables = new OrderedSSTables(v10Bm25Tables, totalOrderingSSTables);
            this.maxFilterThenSortKeys = maxFilterThenSortKeys;
            this.bm25Selectivity = bm25Selectivity;
            this.queryRangeFraction = queryRangeFraction;
            this.completeOrderIndex = completeOrderIndex;
        }

        @Override
        public boolean hasCompleteOrderIndex(Orderer ordering)
        {
            return completeOrderIndex;
        }

        @Override
        public OrderedSSTables v10FilteredOrderSSTables(Orderer ordering)
        {
            return v10FilteredOrderSSTables;
        }

        @Override
        public OrderedSSTables v10Bm25SSTables(Orderer ordering)
        {
            return v10Bm25SSTables;
        }

        @Override
        public int maxFilterThenSortKeys()
        {
            return maxFilterThenSortKeys;
        }

        @Override
        public double queryRangeFraction()
        {
            return queryRangeFraction;
        }

        @Override
        public double estimateAnnSearchCost(Orderer ordering, int limit, long candidates)
        {
            Preconditions.checkArgument(limit > 0, "limit must be > 0");
            var expectedNodes = VectorMemtableIndex.expectedNodesVisited(limit / metrics.sstables,
                                                                         (int) candidates / metrics.sstables,
                                                                         500000);
            int degree = 32;
            return metrics.sstables * (expectedNodes * (ANN_SIMILARITY_COST + Plan.hrs(ANN_EDGELIST_COST) / degree)
                                       + limit * Plan.hrs(Plan.CostCoefficients.ANN_SCORED_KEY_COST));
        }

        @Override
        public double estimateBM25Selectivity(Orderer ordering)
        {
            return bm25Selectivity;
        }
    }

}
