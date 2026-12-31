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
import java.util.Objects;
import javax.annotation.Nullable;

import com.google.common.base.Ascii;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * A place in the document of a column, as it is written: {@code doc.edition.year}, {@code doc.tags[0]} or {@code doc['a b']}.
 */
public final class DocumentPath
{
    /** The member that an index keeps for the partition key. */
    private static final String ID = "_id";

    public final ColumnIdentifier column;
    private final List<Step> steps;
    /** The path of an array if this one begins at its elements, else {@code null}. */
    @Nullable
    private final DocumentPath array;

    /**
     * @param steps at least one
     */
    public DocumentPath(ColumnIdentifier column, List<Step> steps)
    {
        this(column, steps, null);
    }

    private DocumentPath(ColumnIdentifier column, List<Step> steps, @Nullable DocumentPath array)
    {
        this.column = column;
        this.steps = steps;
        this.array = array;
    }

    /**
     * @return the path of each element of this array, for the conditions in {@code CONTAINS (..)}
     */
    public DocumentPath element()
    {
        return new DocumentPath(column, List.of(), this);
    }

    /**
     * @param others from this element on
     */
    public DocumentPath in(List<Step> others)
    {
        return new DocumentPath(column, others, array);
    }

    /**
     * @return whether it goes through any element of an array, as {@code doc.items[*].color} does
     */
    public boolean hasAnyElement()
    {
        return !arrays().isEmpty();
    }

    /**
     * @return the paths before each {@code [*]}, each of which begins at the elements of the one before
     */
    public List<DocumentPath> arrays()
    {
        List<DocumentPath> arrays = new ArrayList<>();
        DocumentPath from = this;
        for (int star = from.star(); star >= 0; star = from.star())
        {
            DocumentPath before = new DocumentPath(column, from.steps.subList(0, star), from.array);
            arrays.add(before);
            from = new DocumentPath(column, from.steps.subList(star + 1, from.steps.size()), before);
        }
        return arrays;
    }

    /**
     * @return the path behind the last {@code [*]}, or this one if there is none
     */
    public DocumentPath ofElement()
    {
        List<DocumentPath> arrays = arrays();
        if (arrays.isEmpty())
            return this;
        int star = steps.size() - 1;
        while (!steps.get(star).isStar())
            star--;
        return new DocumentPath(column, steps.subList(star + 1, steps.size()), arrays.get(arrays.size() - 1));
    }

    private int star()
    {
        // the document itself is no array
        for (int i = array == null ? 1 : 0; i < steps.size(); i++)
        {
            if (steps.get(i).isStar())
                return i;
        }
        return -1;
    }

    /**
     * @return whether it begins at an element of an array
     */
    public boolean isInElement()
    {
        return array != null;
    }

    /**
     * @return the path of the array in whose elements it begins
     */
    public DocumentPath array()
    {
        return array;
    }

    /**
     * @return the term of the only step, if it is in brackets, else {@code null}. {@code m['k']} can also be an entry of a map
     */
    @Nullable
    Term.Raw onlyKey()
    {
        return array == null && steps.size() == 1 ? steps.get(0).term : null;
    }

    /**
     * @return the steps in a document as {@link EscapedPaths} has them without escapes, where a name of digits and a place differ. Upper case stays, whether or not a name is quoted
     */
    public List<String> names()
    {
        List<String> names = new ArrayList<>(steps.size());
        for (Step step : steps)
        {
            String name = step.name != null ? step.name : nameOrPlace(step.term);
            // a document is an object, so its first step is a member
            names.add(array == null && names.isEmpty() && EscapedPaths.isEither(name) || EscapedPaths.memberName(name) == null ? name : EscapedPaths.member(name));
        }
        if (array == null && names.get(0).equals(ID))
            throw new InvalidRequestException(String.format("%s.%s can't be searched, as the index has the key of the row under this name. Use a condition on the key column", column.toCQLString(), ID));
        return names;
    }

    private String nameOrPlace(@Nullable Term.Raw term)
    {
        if (term == null)
            throw new InvalidRequestException(String.format("[*] is not supported in %s", fullName()));
        if (term instanceof Constants.Literal)
        {
            Constants.Literal literal = (Constants.Literal) term;
            if (literal.type == Constants.Type.STRING)
                return literal.getRawText();
            if (literal.type == Constants.Type.INTEGER)
            {
                String place = literal.getRawText();
                if (place.startsWith("-") || place.length() > 1 && place.startsWith("0"))
                    throw new InvalidRequestException(String.format("Invalid place [%s] in %s. The first place is 0, and a place has no leading zeros", place, this));
                return EscapedPaths.position(position(place));
            }
        }
        throw new InvalidRequestException(String.format("Invalid [%s] in %s. A name between quotes or a place must be in the brackets", term.getText(), this));
    }

    private int position(String place)
    {
        int position = EscapedPaths.arrayPosition(place);
        if (position < 0)
            throw new InvalidRequestException(String.format("Invalid place [%s] in %s. It is more than an array can have", place, this));
        return position;
    }

    /**
     * @throws InvalidRequestException if an order by the path isn't possible, because it goes through another element of an array than the first one
     */
    public void checkCanOrder()
    {
        List<Step> first = new ArrayList<>(steps.size());
        boolean isOther = false;
        for (Step step : steps)
        {
            boolean isPlace = step.name == null && (step.term == null || step.term instanceof Constants.Literal && ((Constants.Literal) step.term).type == Constants.Type.INTEGER);
            isOther |= isPlace && (step.term == null || !step.term.getText().equals("0"));
            first.add(isPlace ? Step.inBrackets(Constants.Literal.integer("0")) : step);
        }
        if (isOther)
            throw new InvalidRequestException(String.format("ORDER BY %s isn't supported. An order by an element is only possible for the first one, as in %s", this, new DocumentPath(column, first)));
    }

    DocumentPath withColumn(ColumnIdentifier other)
    {
        return new DocumentPath(other, steps, array == null ? null : array.withColumn(other));
    }

    /**
     * @return whether an index of documents is possible on the column
     */
    public static boolean canHaveDocuments(ColumnMetadata column)
    {
        return column.isRegular() && column.type.unwrap() instanceof UTF8Type;
    }

    /**
     * @throws InvalidRequestException if the column can't have documents, so that this can only be meant as an element or a field of its value
     */
    public void checkIsInDocument(TableMetadata table)
    {
        ColumnMetadata metadata = table.getExistingColumn(column);
        if (!canHaveDocuments(metadata))
            throw new InvalidRequestException(String.format("%s is not supported in this place, as %s is a %s column of the type %s", fullName(), column.toCQLString(),
                                                            Ascii.toLowerCase(metadata.kind.toString()).replace('_', ' '), metadata.type.asCQL3Type()));
    }

    /**
     * @return the path as it is written in its place. One in {@code CONTAINS (..)} begins at the element
     */
    @Override
    public String toString()
    {
        if (array == null)
            return column.toCQLString() + text();
        // a clause for an element can begin with a name, but not with brackets
        if (!steps.isEmpty() && steps.get(0).term instanceof Constants.Literal && ((Constants.Literal) steps.get(0).term).type == Constants.Type.STRING)
        {
            List<Step> all = new ArrayList<>(steps);
            all.set(0, Step.named(((Constants.Literal) steps.get(0).term).getRawText(), true));
            return new DocumentPath(column, all, array).toString();
        }
        String text = text();
        return text.startsWith(".") ? text.substring(1) : text;
    }

    /**
     * @return the path from the column on, for messages
     */
    public String fullName()
    {
        return array == null ? toString() : array.fullName() + "[*]" + text();
    }

    /**
     * @return the steps, as they are written behind what they begin at
     */
    String text()
    {
        StringBuilder text = new StringBuilder();
        for (Step step : steps)
        {
            if (step.name == null)
                text.append('[').append(step.term == null ? "*" : step.term.getText()).append(']');
            else
                text.append('.').append(step.isQuoted ? '"' + step.name.replace("\"", "\"\"") + '"' : step.name);
        }
        return text.toString();
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof DocumentPath && fullName().equals(((DocumentPath) other).fullName());
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(fullName());
    }

    public static final class Step
    {
        @Nullable
        private final String name;
        private final boolean isQuoted;
        /** In brackets, {@code null} for a star. */
        @Nullable
        private final Term.Raw term;

        private Step(@Nullable String name, boolean isQuoted, @Nullable Term.Raw term)
        {
            this.name = name;
            this.isQuoted = isQuoted;
            this.term = term;
        }

        private boolean isStar()
        {
            return name == null && term == null;
        }

        public static Step named(String name, boolean isQuoted)
        {
            return new Step(name, isQuoted, null);
        }

        /**
         * @param term {@code null} for a star
         */
        public static Step inBrackets(@Nullable Term.Raw term)
        {
            return new Step(null, false, term);
        }
    }
}
