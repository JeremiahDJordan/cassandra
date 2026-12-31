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

package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.base.Joiner;

import org.apache.cassandra.cql3.restrictions.GeoRestriction;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * A condition on places in the document of a column. A search in an index of the documents answers it, see
 * {@link org.apache.cassandra.cql3.restrictions.DocumentSearch}, so it never becomes a restriction of a column. Only {@code m['k'] = 1} on a map is written the same way.
 */
public final class PathRelation extends Relation
{
    public static final String PATHS_NOT_SUPPORTED = "Document paths such as %s can only be used in the WHERE and ORDER BY clauses of a SELECT";

    public enum Form
    {
        /** On the value at the path. */
        VALUE,
        /** On the number of elements of the array at the path. */
        LENGTH,
        /** Whether the path is there at all, with {@link Operator#IS_NULL} or {@link Operator#IS_NOT}. */
        MISSING,
        /** A geo function of the place at the path. */
        GEO
    }

    public final Form form;
    /** One, but for words that are looked for at several. */
    public final List<DocumentPath> paths;
    /** {@code null} if the condition has {@link #inValues}. */
    @Nullable
    private final Term.Raw value;
    /** Values of IN, or the arguments of a geo function. */
    @Nullable
    private final List<Term.Raw> inValues;
    /** The escape of a pattern, or the edits of a text that can have typing errors. {@code null} if it isn't written. */
    @Nullable
    public final Term.Raw modifier;
    @Nullable
    public final GeoRestriction.Kind geo;

    private PathRelation(Form form, List<DocumentPath> paths, Operator operator, @Nullable Term.Raw value, @Nullable List<Term.Raw> inValues, @Nullable Term.Raw modifier, @Nullable GeoRestriction.Kind geo)
    {
        this.form = form;
        this.paths = paths;
        this.relationType = operator;
        this.value = value;
        this.inValues = inValues;
        this.modifier = modifier;
        this.geo = geo;
    }

    public PathRelation(DocumentPath path, Operator operator, Term.Raw value)
    {
        this(Form.VALUE, List.of(path), operator, value, null, null, null);
    }

    /**
     * @param operator {@link Operator#IN} or its negation
     */
    public static PathRelation in(DocumentPath path, Operator operator, List<Term.Raw> values)
    {
        return new PathRelation(Form.VALUE, List.of(path), operator, null, values, null, null);
    }

    public static PathRelation length(DocumentPath path, Operator operator, Term.Raw length)
    {
        return new PathRelation(Form.LENGTH, List.of(path), operator, length, null, null, null);
    }

    public static PathRelation missing(DocumentPath path, boolean isMissing)
    {
        return new PathRelation(Form.MISSING, List.of(path), isMissing ? Operator.IS_NULL : Operator.IS_NOT, Constants.NULL_LITERAL, null, null, null);
    }

    public static PathRelation words(List<DocumentPath> paths, Term.Raw words)
    {
        return new PathRelation(Form.VALUE, paths, Operator.ANALYZER_MATCHES, words, null, null, null);
    }

    public static PathRelation pattern(DocumentPath path, Operator operator, Term.Raw pattern, @Nullable Term.Raw modifier)
    {
        return new PathRelation(Form.VALUE, List.of(path), operator, pattern, null, modifier, null);
    }

    public static PathRelation geoDistance(DocumentPath path, Term.Raw point, Operator operator, Term.Raw distance)
    {
        GeoRestriction.Kind kind = operator == Operator.LTE ? GeoRestriction.Kind.DISTANCE_LTE : GeoRestriction.Kind.DISTANCE_LT;
        return new PathRelation(Form.GEO, List.of(path), operator, null, List.of(point, distance), null, kind);
    }

    public static PathRelation geo(DocumentPath path, GeoRestriction.Kind kind, List<Term.Raw> arguments)
    {
        return new PathRelation(Form.GEO, List.of(path), Operator.GEO, null, arguments, null, kind);
    }

    /**
     * @return the same condition at another path
     */
    PathRelation at(DocumentPath path)
    {
        return new PathRelation(form, List.of(path), relationType, value, inValues, modifier, geo);
    }

    private boolean isComparison()
    {
        return relationType == Operator.EQ || relationType == Operator.NEQ || relationType == Operator.ANALYZER_MATCHES || isSlice();
    }

    private boolean isFuzzy()
    {
        return relationType == Operator.FUZZY || relationType == Operator.TOKEN_FUZZY || relationType == Operator.NOT_FUZZY || relationType == Operator.NOT_TOKEN_FUZZY;
    }

    public ColumnIdentifier column()
    {
        return paths.get(0).column;
    }

    /**
     * @return the condition on an entry of a map that is written in the same way, or on another column that can't have documents, or {@code null} if it is one on a document
     */
    @Nullable
    private SingleColumnRelation ofColumn(TableMetadata table)
    {
        Term.Raw key = paths.get(0).onlyKey();
        ColumnMetadata metadata = table.getColumn(column());
        if (paths.size() > 1 || key == null || form != Form.VALUE || !isComparison() || metadata == null || DocumentPath.canHaveDocuments(metadata))
            return null;
        return new SingleColumnRelation(column(), key, relationType, value);
    }

    /**
     * @return whether it is a condition on a document
     */
    public boolean isOnDocument(TableMetadata table)
    {
        return ofColumn(table) == null;
    }

    /**
     * @throws InvalidRequestException if a column has another type than text, with an error about what conditions this type has
     */
    public void checkIsOnDocuments(TableMetadata table)
    {
        for (DocumentPath path : paths)
        {
            ColumnMetadata metadata = table.getExistingColumn(path.column);
            if (path.onlyKey() != null && form == Form.VALUE && paths.size() == 1 && metadata.type.unwrap() instanceof MapType)
                throw new InvalidRequestException(SingleColumnRelation.MAP_ENTRY_OPERATORS);
            path.checkIsInDocument(table);
        }
    }

    @Override
    public Restriction toRestriction(TableMetadata table, VariableSpecifications boundNames, @Nullable IndexRegistry indexRegistry, IndexHints indexHints)
    {
        SingleColumnRelation ofColumn = ofColumn(table);
        if (ofColumn == null)
        {
            checkIsOnDocuments(table);
            throw notSupported();
        }
        return ofColumn.toRestriction(table, boundNames, indexRegistry, indexHints);
    }

    private InvalidRequestException notSupported()
    {
        return new InvalidRequestException(String.format(PATHS_NOT_SUPPORTED, paths.get(0).fullName()));
    }

    @Override
    @Nullable
    public Term.Raw getValue()
    {
        return value;
    }

    @Override
    @Nullable
    public List<Term.Raw> getInValues()
    {
        return inValues;
    }

    @Override
    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        if (!column().equals(from))
            return this;
        List<DocumentPath> renamed = new ArrayList<>(paths.size());
        for (DocumentPath path : paths)
            renamed.add(path.withColumn(to));
        return new PathRelation(form, renamed, relationType, value, inValues, modifier, geo);
    }

    @Override
    public String toCQLString()
    {
        return toCQLString(paths.size() == 1 ? paths.get(0).toString() : '(' + Joiner.on(", ").join(paths) + ')');
    }

    /**
     * @param path as it is written
     */
    String toCQLString(String path)
    {
        if (form == Form.MISSING)
            return before(path) + (relationType == Operator.IS_NULL ? "IS MISSING" : "IS NOT MISSING");
        if (form == Form.GEO)
        {
            if (geo == GeoRestriction.Kind.DISTANCE_LT || geo == GeoRestriction.Kind.DISTANCE_LTE)
                return geo.function + '(' + path + ", " + inValues.get(0).getText() + ") " + relationType + ' ' + inValues.get(1).getText();
            StringBuilder builder = new StringBuilder(geo.function).append('(').append(path);
            for (Term.Raw argument : inValues)
                builder.append(", ").append(argument.getText());
            return builder.append(')').toString();
        }
        if (form == Form.LENGTH)
            path = "collection_count(" + path + ')';
        if (inValues != null)
            return before(path) + relationType + ' ' + '(' + Joiner.on(", ").join(inValues) + ')';
        return before(path) + relationType + ' ' + value.getText() + (modifier == null ? "" : (isFuzzy() ? "~" : " ESCAPE ") + modifier.getText());
    }

    /**
     * The path of an element itself has no text.
     */
    private static String before(String path)
    {
        return path.isEmpty() ? "" : path + ' ';
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, @Nullable IndexRegistry indexRegistry, IndexHints indexHints)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames, @Nullable IndexRegistry indexRegistry, IndexHints indexHints)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table, VariableSpecifications boundNames, Bound bound, boolean inclusive)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table, VariableSpecifications boundNames, boolean isKey)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newContainsElementRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        throw notSupported();
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers, Term.Raw raw, String keyspace, VariableSpecifications boundNames)
    {
        throw notSupported();
    }
}
