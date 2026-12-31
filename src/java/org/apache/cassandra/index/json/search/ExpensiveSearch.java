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

package org.apache.cassandra.index.json.search;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.query.Operator;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * What the client is told when a node has refused a search as too expensive. The node sends the reason alone, so the coordinator says what in the query can be
 * the cause and what helps. Everything in the text is from the query and the options of the index, as the rows and words of a table can be of another tenant.
 * <p>
 * Drivers replace the text of a failed read by their own, so this is an invalid request for them.
 */
public final class ExpensiveSearch extends InvalidRequestException
{
    /** Of a query. */
    private static final int MAX_CAUSES = 3;
    private static final int MAX_WORDS = 3;

    /** What can be the cause, for the client and, without anything from the query, for logs. */
    private static final class Causes
    {
        private final List<String> texts = new ArrayList<>();
        private final Set<String> kinds = new LinkedHashSet<>();

        private void add(String kind, String text)
        {
            kinds.add(kind);
            texts.add(text);
        }
    }

    @Override
    public boolean countsAsFailure()
    {
        return true;
    }

    private ExpensiveSearch(String message, String redactedMessage, ReadFailureException failure)
    {
        super(message, redactedMessage);
        initCause(failure);
    }

    /**
     * @param isNarrow whether all words count because the filter keeps few rows
     * @param isLaterPage whether the rows were counted before an earlier page
     * @return the failure of any part of a query, with a text for the client if a node has refused it as too expensive
     */
    public static CassandraException explain(ReadFailureException failure, ReadCommand command, boolean isNarrow, boolean isLaterPage)
    {
        if (!isTooExpensive(failure))
            return failure;
        Causes causes = new Causes();
        if (isNarrow && isLaterPage)
            causes.add("more rows on a later page", "The filter may keep many more rows than when the search began. Start it again from its first page");
        else if (isNarrow)
            causes.add("rows of the filter", "The filter may keep many more rows than a replica has counted, or the search took too long");
        addFilter(command, causes);
        SortOrder sort = AbstractJsonIndex.expression(command).query().sort();
        if (sort != null && sort.search() != null)
            addSearch(command, causes);
        if (sort != null && sort.isByPath() && AbstractJsonIndex.expression(command).query().filter().kind() != Filter.Kind.EVERY_DOCUMENT)
            causes.add("order by a path", "The order by " + EscapedPaths.quote(sort.path()) + " may go through many rows that the filter leaves out");
        if (sort != null && sort.fields().size() > 1 && areRowsMerged(command))
            causes.add("order by several columns", "Of the rows that were updated, those with the same " + EscapedPaths.quote(sort.path()) +
                                                   " may be too many for an order by several columns. Another first column helps, or a condition on this one");
        return explain(failure, command, causes, true);
    }

    /**
     * @return the failure of the round that counts the rows of the filter
     */
    static CassandraException explainFilter(ReadFailureException failure, ReadCommand command)
    {
        if (!isTooExpensive(failure))
            return failure;
        Causes causes = new Causes();
        addFilter(command, causes);
        return explain(failure, command, causes, true);
    }

    /**
     * @param helpsCondition whether the search would not fail with fewer rows of the filter
     * @return the failure of the round that looks for the words of the search
     */
    static CassandraException explainWords(ReadFailureException failure, ReadCommand command, boolean helpsCondition)
    {
        if (!isTooExpensive(failure))
            return failure;
        Causes causes = new Causes();
        addSearch(command, causes);
        return explain(failure, command, causes, helpsCondition);
    }

    /**
     * For a query without an order, which is a usual read of the token ranges.
     */
    public static PartitionIterator explainFailures(PartitionIterator rows, ReadCommand command)
    {
        return new PartitionIterator()
        {
            @Override
            public boolean hasNext()
            {
                try
                {
                    return rows.hasNext();
                }
                catch (ReadFailureException e)
                {
                    throw explain(e, command, false, false);
                }
            }

            @Override
            public RowIterator next()
            {
                try
                {
                    return rows.next();
                }
                catch (ReadFailureException e)
                {
                    throw explain(e, command, false, false);
                }
            }

            @Override
            public void close()
            {
                rows.close();
            }
        };
    }

    static boolean isTooExpensive(ReadFailureException failure)
    {
        return failure.failureReasonByEndpoint.containsValue(RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE);
    }

    private static ExpensiveSearch explain(ReadFailureException failure, ReadCommand command, Causes causes, boolean helpsCondition)
    {
        // programs look for this sentence
        String refusal = "The search on index " + AbstractJsonIndex.expression(command).getTargetIndex().name + " is too expensive.";
        StringBuilder message = new StringBuilder(refusal);
        for (int i = 0; i < Math.min(causes.texts.size(), MAX_CAUSES); i++)
            message.append(' ').append(causes.texts.get(i)).append('.');
        if (helpsCondition)
            message.append(" Another condition in the filter helps as well.");
        String redactedMessage = causes.kinds.isEmpty() ? refusal : refusal + " Possible causes: " + String.join(", ", causes.kinds);
        return new ExpensiveSearch(message.toString(), redactedMessage, failure);
    }

    private static boolean areRowsMerged(ReadCommand command)
    {
        for (Index index : command.indexQueryPlan().getIndexes())
        {
            if (index instanceof AbstractJsonIndex && ((AbstractJsonIndex) index).restrictsColumnsByValue())
                return true;
        }
        return false;
    }

    private static void addFilter(ReadCommand command, Causes causes)
    {
        for (Index index : command.indexQueryPlan().getIndexes())
            if (index instanceof AbstractJsonIndex)
                addFilter(AbstractJsonIndex.expression(command).query().filter(), (AbstractJsonIndex) index, causes);
    }

    private static void addSearch(ReadCommand command, Causes causes)
    {
        JsonExpression expression = AbstractJsonIndex.expression(command);
        TextQuery search = expression.query().sort().search();
        addSearch(search, expression.textPaths(search), causes);
    }

    private static void addFilter(Filter filter, AbstractJsonIndex index, Causes causes)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                    addFilter(member, index, causes);
                break;
            case TEXT:
                addSearch(((Filter.TextMatch) filter).query(), ((Filter.TextMatch) filter).paths(), causes);
                break;
            case PHRASE:
                Filter.PhraseMatch phrase = (Filter.PhraseMatch) filter;
                String path = EscapedPaths.quote(phrase.path());
                if (phrase.phrase().exact() != null)
                {
                    causes.add("a phrase", "The documents with all words of the phrase at " + path + " may be too many, as the places of the words are compared in each. Use a rarer word");
                    break;
                }
                causes.add("a phrase", phrase.isNegated() ? "To know that a document doesn't have the phrase at " + path + ", it has to be read"
                                                         : "The documents with all words of the phrase at " + path + " may be too many, as each is read to " +
                                                           "find the words in their order. Use a rarer word");
                break;
            case ELEMENTS:
                addElements((Filter.ElementMatch) filter, "", index, causes);
                break;
            case CONDITION:
                Filter.Condition condition = (Filter.Condition) filter;
                if (condition.isAtLaterPosition())
                    causes.add("a position in an array", String.format("The documents with such an element at %s may be too many, as each is read to know its place", EscapedPaths.quote(condition.path())));
                else if (condition.operator().isPattern())
                    causes.add("a " + kindOfPattern(condition), ofPattern(condition, condition.path(), index));
                else if ((condition.operator() == Operator.SIZE || condition.operator() == Operator.NOT_SIZE) && !condition.ranges().isEmpty())
                    causes.add("a range of lengths", String.format("The arrays with a length in the range at %s may be too many. Make the range narrower", EscapedPaths.quote(condition.path())));
                else if ((condition.operator() == Operator.ELEM_MATCH || condition.operator() == Operator.NOT_ELEM_MATCH) && !condition.ranges().isEmpty())
                    causes.add("a range of elements", String.format("The arrays with an element in the range at %s may be too many. Make the range narrower",
                                                           EscapedPaths.quote(condition.path())));
                else if (condition.operator() == Operator.GEO_WITHIN)
                    causes.add("an area", String.format("The area at %s may be too wide, as the points at the same latitudes and longitudes " +
                                                           "count too. Make it smaller. A document with an array there is read for any area, " +
                                                           "unless another condition excludes it", EscapedPaths.quote(condition.path())));
                else if (condition.operator() == Operator.NOT_GEO_WITHIN)
                    causes.add("an area", "To know that a document has no point in the area at " + EscapedPaths.quote(condition.path()) + ", it has to be read");
                break;
            default:
        }
    }

    /**
     * @param outer the path of the element that the array is in, with a separator behind it, or nothing if it is in the document
     */
    private static void addElements(Filter.ElementMatch elements, String outer, AbstractJsonIndex index, Causes causes)
    {
        String path = outer + elements.path();
        Filter filter = elements.filter();
        if (filter.kind() == Filter.Kind.CONDITION && ((Filter.Condition) filter).operator().isPattern() && !((Filter.Condition) filter).operator().isNegation() && !elements.isNegated())
        {
            Filter.Condition pattern = (Filter.Condition) filter;
            causes.add("a " + kindOfPattern(pattern), ofPattern(pattern, ofElement(path) + (pattern.path().isEmpty() ? "" : "." + pattern.path()), index));
        }
        else if (filter.kind() == Filter.Kind.ELEMENTS && !elements.isNegated())
            addElements((Filter.ElementMatch) filter, ofElement(path) + '.', index, causes);
        else if (elements.isNegated() || hasNegation(filter))
            causes.add("elements without a value", String.format("To know whether an element at %s lacks a value, the document has to be read", EscapedPaths.quote(path)));
        else
            causes.add("conditions on one element", String.format("The documents where some elements at %s meet the conditions may be too many, as each is read to find one element that meets them all",
                                                                  EscapedPaths.quote(path)));
    }

    private static String ofElement(String array)
    {
        return array + '.' + EscapedPaths.escape(EscapedPaths.ANY);
    }

    private static boolean hasNegation(Filter filter)
    {
        switch (filter.kind())
        {
            case AND:
            case OR:
                for (Filter member : ((Filter.Group) filter).members())
                {
                    if (hasNegation(member))
                        return true;
                }
                return false;
            case CONDITION:
                return ((Filter.Condition) filter).operator().isNegation();
            case ELEMENTS:
                return ((Filter.ElementMatch) filter).isNegated() || hasNegation(((Filter.ElementMatch) filter).filter());
            default:
                return false;
        }
    }

    private static String kindOfPattern(Filter.Condition condition)
    {
        switch (condition.operator())
        {
            case FUZZY:
            case NOT_FUZZY:
                return "fuzzy text";
            case REGEXP:
            case NOT_REGEXP:
                return "regular expression";
            default:
                return "pattern";
        }
    }

    private static String ofPattern(Filter.Condition condition, String pathFromDocument, AbstractJsonIndex index)
    {
        String indexedPath = EscapedPaths.withoutPositions(pathFromDocument);
        String kind = kindOfPattern(condition);
        String path = EscapedPaths.quote(pathFromDocument);
        JsonValue operand = condition.literals().get(0);
        // the one of a fuzzy text can have options beside the text
        ObjectValue options = operand.kind() == JsonValue.Kind.OBJECT ? (ObjectValue) operand : null;
        boolean hasPrefixLength = options == null || options.get("value") != null;
        JsonValue wanted = options == null ? operand : options.get(hasPrefixLength ? "value" : "near");
        String text = EscapedPaths.quote(((TextValue) wanted).text());
        if (condition.operator() == Operator.NOT_LIKE || condition.operator() == Operator.NOT_FUZZY || condition.operator() == Operator.NOT_REGEXP)
            return String.format("To know that a document doesn't match the %s %s at %s, it has to be read", kind, text, path);
        String cause = String.format("The %s %s at %s may have to be compared with too many strings. ", kind, text, path);
        cause += kind.equals("fuzzy text") ? "Allow fewer edits" + (hasPrefixLength ? ", or give it a longer prefix_length" : "") : "Give it more letters in a row, best at its beginning";
        // a pattern with a fixed beginning is looked up by that, and the option helps only one that has parts of three characters
        if (!index.hasPatternPath(indexedPath) && condition.pattern().prefix().length == 0 && !condition.pattern().grams().isEmpty())
            cause += ". To have " + EscapedPaths.quote(indexedPath) + " in the " + AbstractJsonIndex.PATTERN_PATHS_OPTION + " of the index helps";
        return cause;
    }

    private static void addSearch(TextQuery search, String paths, Causes causes)
    {
        if (search.isAnyWord())
        {
            causes.add("any word", "The rows with a word at " + EscapedPaths.quote(paths) + " may be too many");
            return;
        }
        Set<String> others = new TreeSet<>();
        boolean hasPattern = false;
        for (TextQuery.Word word : search.words())
        {
            String text = EscapedPaths.quote(word.text());
            if (word.pattern() == null)
            {
                others.add(text);
                continue;
            }
            hasPattern = true;
            // the same word can be looked for in two kinds of fields
            if (word.isAlternative())
                continue;
            String place = text + " at " + EscapedPaths.quote(paths);
            if (word.isLike())
                causes.add("a pattern of a word", "The words like " + place + " may be too many. Give more letters, best at the beginning");
            else if (word.pattern().isPrefix())
                causes.add("the start of a word", "The words that begin with " + place + " may be too many. Give more letters");
            else
                causes.add("a fuzzy word", "The words near to " + place + " may be too many. Allow fewer edits, or give a longer prefix_length");
        }
        if (hasPattern || others.isEmpty())
            return;
        List<String> named = new ArrayList<>(others).subList(0, Math.min(others.size(), MAX_WORDS));
        causes.add("frequent words", "The search for " + String.join(", ", named) + (named.size() < others.size() ? " and other words" : "") + " at " + EscapedPaths.quote(paths) +
                   " may find too many rows. Add a rarer word");
    }
}
