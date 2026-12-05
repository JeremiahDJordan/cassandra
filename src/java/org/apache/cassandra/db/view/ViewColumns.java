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

package org.apache.cassandra.db.view;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.MultiColumnRelation;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.SingleColumnRelation;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;

/**
 * The roles of the base columns of a view in DSE's format (see {@link ViewMetadata.Version#V1}), as DSE 6.7 and later
 * derive them from the view's definition and its base table. A regular base column in the view's primary key, and a
 * filtered column the view doesn't select, has a hidden column, which is required for the liveness of the view's rows;
 * a filtered column the view selects is itself required. When the view has neither, every base column it doesn't
 * select has a hidden column that keeps the view's rows live but isn't required.
 */
public final class ViewColumns
{
    /** The prefix of the names of hidden columns: {@code .c} for base column {@code c}. */
    public static final String HIDDEN_COLUMN_PREFIX = ".";

    private final TableMetadata base;
    private final ViewMetadata view;
    private final List<ColumnMetadata> regularBaseColumnsInViewPrimaryKey;
    private final Set<ColumnIdentifier> filteredNonPrimaryKeyColumns;
    private final boolean hasLivenessColumns;

    private ViewColumns(TableMetadata base, ViewMetadata view)
    {
        this.base = base;
        this.view = view;

        List<ColumnMetadata> inViewPrimaryKey = new ArrayList<>();
        for (ColumnMetadata viewColumn : view.metadata.primaryKeyColumns())
        {
            ColumnMetadata baseColumn = base.getColumn(viewColumn.name);
            if (baseColumn != null && !baseColumn.isPrimaryKeyColumn())
                inViewPrimaryKey.add(baseColumn);
        }
        this.regularBaseColumnsInViewPrimaryKey = Collections.unmodifiableList(inViewPrimaryKey);

        Set<ColumnIdentifier> filtered = new LinkedHashSet<>();
        for (Relation relation : view.whereClause.root().relations())
        {
            if (relation.operator() == Operator.IS_NOT)
                continue;
            if (relation instanceof SingleColumnRelation)
                filtered.add(((SingleColumnRelation) relation).getEntity());
            else if (relation instanceof MultiColumnRelation)
                filtered.addAll(((MultiColumnRelation) relation).getEntities());
        }
        for (ColumnMetadata viewColumn : view.metadata.primaryKeyColumns())
            filtered.remove(viewColumn.name);
        this.filteredNonPrimaryKeyColumns = Collections.unmodifiableSet(filtered);

        this.hasLivenessColumns = primaryKeySize(base) != primaryKeySize(view.metadata) || !filteredNonPrimaryKeyColumns.isEmpty();
    }

    private static int primaryKeySize(TableMetadata table)
    {
        return table.partitionKeyColumns().size() + table.clusteringColumns().size();
    }

    public static ViewColumns create(TableMetadata base, ViewMetadata view)
    {
        return new ViewColumns(base, view);
    }

    public static ColumnIdentifier hiddenColumnName(ColumnIdentifier baseColumn)
    {
        return ColumnIdentifier.getInterned(HIDDEN_COLUMN_PREFIX + baseColumn, true);
    }

    /** The regular base columns in the view's primary key, in the order of the view's primary key. */
    public List<ColumnMetadata> regularBaseColumnsInViewPrimaryKey()
    {
        return regularBaseColumnsInViewPrimaryKey;
    }

    public boolean isRegularBaseColumnInViewPrimaryKey(ColumnMetadata baseColumn)
    {
        for (ColumnMetadata column : regularBaseColumnsInViewPrimaryKey)
        {
            if (column.name.equals(baseColumn.name))
                return true;
        }
        return false;
    }

    /** Whether the view filters on the base column, other than with {@code IS NOT NULL}, outside its primary key. */
    public boolean isFilteredNonPrimaryKey(ColumnMetadata baseColumn)
    {
        return filteredNonPrimaryKeyColumns.contains(baseColumn.name);
    }

    /** Whether the view selects the base column, as a column of its own that CQL shows. */
    public boolean isSelected(ColumnMetadata baseColumn)
    {
        ColumnMetadata viewColumn = view.metadata.getColumn(baseColumn.name);
        return viewColumn != null && !viewColumn.isHidden();
    }

    public boolean hasHiddenColumn(ColumnMetadata baseColumn)
    {
        if (baseColumn.isPrimaryKeyColumn())
            return false;
        if (isRegularBaseColumnInViewPrimaryKey(baseColumn))
            return true;
        return !isSelected(baseColumn) && (isFilteredNonPrimaryKey(baseColumn) || !hasLivenessColumns);
    }

    public boolean isRequiredForLiveness(ColumnMetadata baseColumn)
    {
        return isRegularBaseColumnInViewPrimaryKey(baseColumn) || isFilteredNonPrimaryKey(baseColumn);
    }

    /**
     * How the columns the view stores differ from those DSE derives from its definition and its base table, other than
     * a missing hidden column of a static base column the view doesn't select, which DSE doesn't add when the base gets
     * the column after the view: a missing, extra or mismatching hidden or required column, a hidden column of another
     * type, a required column that isn't simple, or a hidden column with the name of a base column.
     * Empty if they don't.
     */
    public List<String> storedColumnProblems()
    {
        List<String> problems = new ArrayList<>();
        Map<ColumnIdentifier, ColumnMetadata> expected = new LinkedHashMap<>();
        for (ColumnMetadata column : expectedColumns())
            expected.put(column.name, column);

        for (ColumnMetadata stored : view.metadata.columns())
        {
            if (stored.isHidden() && base.getColumn(stored.name) != null)
                problems.add("hidden column " + stored.name + " has the name of a base column");
            if (stored.isRequiredForLiveness() && !stored.isSimple())
                problems.add("required column " + stored.name + " isn't simple");
            ColumnMetadata derived = expected.remove(stored.name);
            if (derived == null)
                problems.add("unexpected " + describe(stored));
            else if (derived.isHidden() != stored.isHidden() || derived.isRequiredForLiveness() != stored.isRequiredForLiveness())
                problems.add(describe(stored) + " where DSE derives " + describe(derived));
            else if (!derived.type.equals(stored.type))
                problems.add(describe(stored) + " of type " + stored.type.asCQL3Type() + " where DSE derives " + derived.type.asCQL3Type());
        }
        for (ColumnMetadata missing : expected.values())
        {
            ColumnMetadata baseColumn = missing.isHidden()
                                        ? base.getColumn(ColumnIdentifier.getInterned(missing.name.toString().substring(HIDDEN_COLUMN_PREFIX.length()), true))
                                        : null;
            if (baseColumn == null || !baseColumn.isStatic())
                problems.add("missing " + describe(missing));
        }
        return problems;
    }

    private static String describe(ColumnMetadata column)
    {
        return (column.isHidden() ? "hidden column " : "column ") + column.name + (column.isRequiredForLiveness() ? " (required)" : "");
    }

    /**
     * The view as DSE derives it from its definition and its base table: the columns of the view with the hidden
     * columns DSE gives it and DSE's required flags.
     */
    public List<ColumnMetadata> expectedColumns()
    {
        List<ColumnMetadata> columns = new ArrayList<>();
        for (ColumnMetadata viewColumn : view.metadata.columns())
        {
            if (viewColumn.isHidden())
                continue;
            ColumnMetadata baseColumn = base.getColumn(viewColumn.name);
            boolean required = baseColumn != null && !viewColumn.isPrimaryKeyColumn() && isFilteredNonPrimaryKey(baseColumn);
            columns.add(viewColumn.withViewFlags(false, required));
        }
        for (ColumnMetadata baseColumn : base.columns())
        {
            if (hasHiddenColumn(baseColumn))
                columns.add(new ColumnMetadata(view.metadata.keyspace, view.metadata.name, hiddenColumnName(baseColumn.name), baseColumn.type,
                                               ColumnMetadata.NO_POSITION, ColumnMetadata.Kind.REGULAR, null)
                            .withViewFlags(true, isRequiredForLiveness(baseColumn)));
        }
        return columns;
    }
}
