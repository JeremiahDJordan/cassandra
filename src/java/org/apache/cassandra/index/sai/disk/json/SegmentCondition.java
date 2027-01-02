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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import com.google.common.collect.Iterables;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * What a filter asks of a document. A row matches a filter if it matches all of its conditions. More rows than the right ones can match, because
 * long strings are cut in the keys, but never fewer.
 */
public final class SegmentCondition
{
    enum Kind
    {
        ANY_OF, RANGE, EXISTS,
        /** A string at the path, or an element of the array there, matches {@link #pattern}. */
        PATTERN,
        /** An element of the array at the path, or its length, has a key {@link #from} one bound {@link #to} the other. */
        ELEMENT_IN_RANGE,
        /** At least one of the {@link #members} matches. */
        UNION,
        /** All members match. */
        INTERSECTION,
        /** The documents that the only member doesn't match. */
        NOT,
        /** The {@link #text words} of analyzed paths. */
        TEXT,
        /** The documents among some {@link #rows}. */
        ROWS,
        /** One of the other kinds in a segment of which the {@link FilterCache} has the rows. */
        KEPT
    }

    /** A pattern walks fewer keys the fewer rows the others leave, and a long walk costs the same for any number of rows. */
    public static final Comparator<SegmentCondition> CHEAPEST_FIRST = Comparator.comparing(SegmentCondition::isPattern).thenComparing(SegmentCondition::isLongWalk)
                                                                                .thenComparingInt(SegmentCondition::lookups);

    private static final HashCode NO_ID = HashCode.fromInt(0);
    /** How many members of an object or an array are looked for. */
    public static final int MAX_MEMBERS = 8;
    private static final String ANY_ELEMENT = '.' + EscapedPaths.escape(EscapedPaths.ANY);
    private static final String FIRST_ELEMENT = '.' + EscapedPaths.escape(EscapedPaths.position(0));
    /** Documents with more levels than this aren't indexed whole, so searches read them. */
    private static final int MAX_LEVELS = 100;

    final Kind kind;
    /** The start of the keys with the values of the path, for the first three kinds. */
    @Nullable
    final byte[] prefix;
    /** The keys wanted for {@link Kind#ANY_OF}, ascending and each once. A key stands for a value at the path, an element, or a length. */
    final List<byte[]> keys = new ArrayList<>();
    /** The bounds of a range of values or elements, the first key in it and the first one after it. */
    @Nullable
    final byte[] from;
    @Nullable
    final byte[] to;
    @Nullable
    final StringPattern pattern;
    /** Of a pattern: the segments whose strings this search has paid for, {@link SegmentReader#id}. */
    @Nullable
    final Set<Long> walked;
    /** The keys that all rows have with a string that matches, if the segments have such keys for the path. */
    final List<byte[]> grams;
    /** Whether all rows with these keys are taken, so that the documents decide about the strings. */
    private boolean isLeftToDocuments;
    final List<SegmentCondition> members;
    @Nullable
    final TextQuery text;
    /** Of the search that has the condition, for a pattern, words, many values, a range or an intersection. */
    @Nullable
    final SearchLimit work;
    @Nullable
    final ListedRows rows;
    /** For {@link Kind#ROWS} in all segments of a search, in place of the {@link #rows} of one: those of each segment and of each shard. */
    @Nullable
    private Map<SegmentReader, Supplier<ListedRows>> listsBySegment;
    @Nullable
    private Map<MemorySearch.Shard, Supplier<int[]>> rowsByShard;
    @Nullable
    private Map<MemorySearch.Shard, RowTest> testsByShard;
    /** Whether it is about the whole value at a path, of which a segment can have a part. */
    private boolean needsWholeValue;
    private boolean isExact = true;
    /** Whether it is exact but for the rows that {@link SegmentMatches#addDoubtful} tells. */
    private boolean hasKnownDoubts;
    /** A search can leave a condition to the documents in just one of its segments. */
    boolean wasSkipped;
    /** As of {@link #id}, {@link #NO_ID} if it has none. */
    @Nullable
    private HashCode id;

    /**
     * The documents among the rows, for a search in one segment.
     */
    SegmentCondition(@Nullable ListedRows rows)
    {
        this.rows = rows;
        this.work = null;
        this.pattern = null;
        this.walked = null;
        this.grams = Collections.emptyList();
        this.kind = Kind.ROWS;
        this.prefix = null;
        this.from = null;
        this.to = null;
        this.members = Collections.emptyList();
        this.text = null;
    }

    /**
     * Some documents of each segment and shard.
     *
     * @param lists gives a list of the rows of each segment to each user of the condition
     * @param rowsByShard ascending, asked for by each user, too
     */
    public static SegmentCondition rows(Map<SegmentReader, Supplier<ListedRows>> lists, Map<MemorySearch.Shard, Supplier<int[]>> rowsByShard)
    {
        SegmentCondition condition = new SegmentCondition((ListedRows) null);
        condition.listsBySegment = lists;
        condition.rowsByShard = rowsByShard;
        condition.isExact = false;
        return condition;
    }

    /**
     * The documents that aren't among some.
     *
     * @param lists as for {@link #rows}
     */
    public static SegmentCondition notRows(Map<SegmentReader, Supplier<ListedRows>> lists, Map<MemorySearch.Shard, Supplier<int[]>> rowsByShard)
    {
        SegmentCondition rows = rows(lists, rowsByShard);
        rows.isExact = true;
        return not(rows);
    }

    /**
     * The documents that aren't among some, which are only told of single rows.
     *
     * @param lists as for {@link #rows}
     * @param tests for each shard whether a row is one of them
     */
    public static SegmentCondition notRowsOf(Map<SegmentReader, Supplier<ListedRows>> lists, Map<MemorySearch.Shard, RowTest> tests)
    {
        SegmentCondition rows = rows(lists, Map.of());
        rows.isExact = true;
        rows.testsByShard = tests;
        return not(rows);
    }

    /**
     * @return whether {@link #leavesOut} tells which rows of a shard match
     */
    boolean isTest()
    {
        return kind == Kind.NOT && members.get(0).testsByShard != null;
    }

    boolean leavesOut(MemorySearch.Shard shard, int row) throws IOException
    {
        RowTest test = members.get(0).testsByShard.get(shard);
        return test != null && test.contains(row);
    }

    SegmentCondition in(SegmentReader segment)
    {
        if (listsBySegment == null)
            return this;
        Supplier<ListedRows> rows = listsBySegment.get(segment);
        return new SegmentCondition(rows == null ? RowRuns.NONE : rows.get());
    }

    /**
     * A part of a row deletes something that another part can have in one of the columns.
     *
     * @param columns their paths
     */
    public static SegmentCondition hasDeletion(Collection<String> columns)
    {
        List<SegmentCondition> any = new ArrayList<>(columns.size() + 1);
        any.add(new SegmentCondition(Kind.ANY_OF, ""));
        for (String column : columns)
            any.add(new SegmentCondition(Kind.ANY_OF, column));
        int i = 0;
        any.get(i++).addKey("", SegmentKeys.DELETION, new byte[0]);
        for (String column : columns)
            any.get(i++).addKey(column, SegmentKeys.DELETION, new byte[0]);
        return union(any);
    }

    /**
     * A part of a row deletes something of one column, but not of the whole row.
     */
    public static SegmentCondition hasDeletionOnlyIn(String column)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, column);
        condition.addKey(column, SegmentKeys.DELETION, new byte[0]);
        return condition;
    }

    /**
     * A part of a row deletes all that older ones have of a collection, so that they have nothing of it.
     */
    public static SegmentCondition hasDeletionOfAll(String column)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, column);
        condition.addKey(column, SegmentKeys.DELETION, new byte[]{ SegmentKeys.OF_ALL });
        return condition;
    }

    /**
     * A part of a row has neither a row marker nor a value that is indexed. Only a read tells whether the row is there.
     */
    public static SegmentCondition hasNoValue()
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, "");
        condition.addKey("", SegmentKeys.NO_VALUE, new byte[0]);
        return condition;
    }

    RowSet in(MemorySearch.Shard shard)
    {
        Supplier<int[]> rows = rowsByShard.get(shard);
        return RowSet.of(rows == null ? new int[0] : rows.get().clone());
    }

    /**
     * @return whether each document of a divided row can tell that the row doesn't match, if none of the others matches
     */
    public boolean isKnownFromParts()
    {
        if (needsWholeValue || kind == Kind.NOT)
            return false;
        // one of all is enough, and of alternatives each has to
        for (SegmentCondition member : members)
        {
            if (member.isKnownFromParts() == isIntersection())
                return isIntersection();
        }
        return !isIntersection();
    }

    /**
     * @return whether one of the documents of a divided row matches by itself if the row does
     */
    public boolean isFoundInOnePart()
    {
        if (!isUnion())
            return (kind == Kind.ANY_OF || kind == Kind.RANGE || kind == Kind.EXISTS) && isKnownFromParts();
        for (SegmentCondition member : members)
        {
            if (!member.isFoundInOnePart())
                return false;
        }
        return true;
    }

    /**
     * @return the condition, for a path at which each document of a divided row can have a part of the value
     */
    public SegmentCondition ofWholeValue()
    {
        needsWholeValue = true;
        for (SegmentCondition member : members)
            member.ofWholeValue();
        return this;
    }

    /**
     * @return for a log, the paths of the condition
     */
    public String paths()
    {
        if (members.isEmpty())
            return prefix == null ? "words" : SegmentKeys.path(prefix);
        List<String> paths = new ArrayList<>();
        for (SegmentCondition member : members)
        {
            if (!paths.contains(member.paths()))
                paths.add(member.paths());
        }
        return String.join(", ", paths);
    }

    /**
     * @param texts the analyzed paths of the index
     * @return the columns that it is about, {@code null} if only the whole documents tell
     */
    @Nullable
    public Set<String> columns(@Nullable TextPaths texts)
    {
        Set<String> columns = new LinkedHashSet<>();
        for (SegmentCondition member : members)
        {
            Set<String> ofMember = member.columns(texts);
            if (ofMember == null)
                return null;
            columns.addAll(ofMember);
        }
        for (int i = 0; text != null && i < text.pathCount(); i++)
            columns.add(column(texts.path(text.path(i))));
        if (text != null || !members.isEmpty())
            return columns;
        String path = prefix == null ? "" : SegmentKeys.path(prefix);
        if (path.isEmpty())
            return null;
        columns.add(column(path));
        return columns;
    }

    /**
     * @return the paths that it is about if it has no members, {@code null} if not all of them are known
     */
    @Nullable
    public List<String> paths(@Nullable TextPaths texts)
    {
        List<String> paths = new ArrayList<>();
        for (int i = 0; text != null && i < text.pathCount(); i++)
            paths.add(texts.path(text.path(i)));
        if (text == null && prefix != null)
            paths.add(SegmentKeys.path(prefix));
        for (String path : paths)
        {
            // one for the texts of all members of an object is more than one value
            if (path.isEmpty() || SegmentKeys.isOfAny(path) || text != null && TextPaths.isOfMembers(EscapedPaths.split(path)))
                return null;
        }
        return paths.isEmpty() ? null : paths;
    }

    private static String column(String path)
    {
        return EscapedPaths.join(EscapedPaths.split(path).subList(0, 1));
    }

    /**
     * @return the same for a search that has this one, too, as the memory of a condition is counted once
     */
    public SegmentCondition copy()
    {
        List<SegmentCondition> copies = new ArrayList<>(members.size());
        for (SegmentCondition member : members)
            copies.add(member.copy());
        SegmentCondition copy = kind == Kind.TEXT ? new SegmentCondition(text.copy(), work) : new SegmentCondition(kind, prefix, from, to, pattern, work, copies);
        copy.keys.addAll(keys);
        if (pattern != null)
            copy.grams.addAll(grams);
        copy.isLeftToDocuments = isLeftToDocuments;
        copy.needsWholeValue = needsWholeValue;
        copy.isExact = isExact;
        copy.hasKnownDoubts = hasKnownDoubts;
        return copy;
    }

    /**
     * @return whether the index has a list of exactly the rows that match
     */
    public boolean isExists()
    {
        return kind == Kind.EXISTS;
    }

    public boolean isUnion()
    {
        return kind == Kind.UNION;
    }

    /**
     * @return whether it matches what its only member doesn't
     */
    public boolean isNegation()
    {
        return kind == Kind.NOT;
    }

    public boolean isIntersection()
    {
        return kind == Kind.INTERSECTION;
    }

    public List<SegmentCondition> members()
    {
        return members;
    }

    private SegmentCondition(TextQuery text, SearchLimit work)
    {
        this.work = work;
        this.pattern = null;
        this.walked = null;
        this.grams = Collections.emptyList();
        this.kind = Kind.TEXT;
        this.prefix = null;
        this.from = null;
        this.to = null;
        this.members = Collections.emptyList();
        this.text = text;
        this.rows = null;
    }

    private SegmentCondition(Kind kind, @Nullable byte[] prefix, @Nullable byte[] from, @Nullable byte[] to, List<SegmentCondition> members)
    {
        this(kind, prefix, from, to, null, null, members);
    }

    private SegmentCondition(Kind kind, @Nullable byte[] prefix, @Nullable byte[] from, @Nullable byte[] to, @Nullable StringPattern pattern, @Nullable SearchLimit work, List<SegmentCondition> members)
    {
        this.text = null;
        this.rows = null;
        this.work = work;
        this.kind = kind;
        this.prefix = prefix;
        this.from = from;
        this.to = to;
        this.pattern = pattern;
        this.walked = pattern == null ? null : ConcurrentHashMap.newKeySet();
        this.grams = pattern == null ? Collections.emptyList() : new ArrayList<>();
        this.members = members;
        boolean areKnown = true;
        for (SegmentCondition member : members)
        {
            isExact &= member.isExact;
            areKnown &= member.isExact || member.hasKnownDoubts;
        }
        hasKnownDoubts = !isExact && areKnown;
    }

    private SegmentCondition(Kind kind, String path)
    {
        this(kind, path, null);
    }

    private SegmentCondition(Kind kind, String path, @Nullable SearchLimit work)
    {
        this(kind, SegmentKeys.prefix(path, SegmentKeys.VALUE), null, null, null, work, Collections.emptyList());
    }

    /**
     * @return the condition, for one whose rows needn't match, as the keys don't tell in which element of an array a value is
     */
    public SegmentCondition notExact()
    {
        isExact = false;
        hasKnownDoubts = false;
        return this;
    }

    /**
     * @return whether no other rows than the right ones match
     */
    public boolean isExact()
    {
        return isExact && !wasSkipped;
    }

    /**
     * @return whether a search has left it to the documents in one of its segments so far
     */
    public boolean wasSkipped()
    {
        return wasSkipped;
    }

    /**
     * @return whether no other rows than the right ones match, or the matches in a segment tell about which of them only the documents decide
     */
    public boolean canBeCounted()
    {
        return (isExact || hasKnownDoubts) && !wasSkipped;
    }

    /**
     * @return whether it is only about the value at the path
     */
    public boolean isAt(String path)
    {
        if (members.isEmpty())
            return prefix != null && Arrays.equals(prefix, SegmentKeys.prefix(path, SegmentKeys.VALUE));
        for (SegmentCondition member : members)
        {
            if (!member.isAt(path))
                return false;
        }
        return true;
    }

    /**
     * @return whether a walk over the values at the path finds only rows that match in segments without arrays there, as it does for a range of them
     */
    public boolean narrowsWalk(String path)
    {
        for (SegmentCondition member : members)
        {
            if (!member.narrowsWalk(path))
                return false;
        }
        return kind == Kind.UNION || (kind == Kind.RANGE || kind == Kind.ELEMENT_IN_RANGE || kind == Kind.EXISTS) && isAt(path);
    }

    /**
     * @param prefix of the values of a path
     */
    boolean isRangeAt(byte[] prefix)
    {
        return kind == Kind.RANGE && Arrays.equals(this.prefix, prefix);
    }

    /**
     * @param prefix of the values of a path
     */
    boolean isExistsAt(byte[] prefix)
    {
        return kind == Kind.EXISTS && Arrays.equals(this.prefix, prefix);
    }

    /**
     * @param prefix of the values of a path
     * @return whether all rows that match are known to have the path
     */
    boolean needsPath(byte[] prefix)
    {
        if (kind != Kind.UNION && kind != Kind.INTERSECTION)
            return kind != Kind.NOT && kind != Kind.TEXT && Arrays.equals(this.prefix, prefix);
        for (SegmentCondition member : members)
        {
            // one of all is enough, and of any one that doesn't need it
            if (member.needsPath(prefix) == (kind == Kind.INTERSECTION))
                return kind == Kind.INTERSECTION;
        }
        return kind == Kind.UNION;
    }

    /**
     * The value at the path, or an element of the array at the path, equals one of the values, none of which is an object or an array.
     *
     * @param path in the form of {@link org.apache.cassandra.index.json.model.EscapedPaths}
     */
    public static SegmentCondition anyOf(String path, JsonValue... values)
    {
        return anyOf(path, Arrays.asList(values), null);
    }

    /**
     * @param work of the search that has the condition
     */
    public static SegmentCondition anyOf(String path, List<JsonValue> values, @Nullable SearchLimit work)
    {
        return anyOf(path, values, work, null);
    }

    /** When cut is given, the caller reads all the rows of those keys separately. */
    public static SegmentCondition anyOf(String path, List<JsonValue> values, @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        return anyOf(path, values, List.of(SegmentKeys.ofValues(path), SegmentKeys.ofElements(path)), work, cut);
    }

    /**
     * An element of the array at the path equals one of the values.
     */
    public static SegmentCondition hasElement(String path, List<JsonValue> values, @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        List<SegmentCondition> any = new ArrayList<>();
        List<JsonValue> scalars = new ArrayList<>(values.size());
        for (JsonValue value : values)
        {
            if (value.isContainer())
            {
                SegmentCondition candidates = intersection(isContainer(ofElement(path, value), value), work).ofWholeValue();
                if (cut != null)
                {
                    cut.add(candidates.copy());
                    candidates.isExact = true;
                }
                any.add(candidates);
            }
            else
                scalars.add(value);
        }
        if (!scalars.isEmpty())
            any.add(anyOf(path, scalars, List.of(SegmentKeys.ofElements(path)), work, cut));
        return any.size() == 1 ? any.get(0) : union(any);
    }

    private static SegmentCondition anyOf(String path, List<JsonValue> values, List<byte[]> prefixes, @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path, work);
        List<byte[]> typedValues = new ArrayList<>(values.size());
        for (JsonValue value : values)
            typedValues.add(SegmentKeys.typedValue(value));
        typedValues.sort(Arrays::compareUnsigned);
        SegmentCondition doubtful = null;
        for (byte[] prefix : prefixes)
        {
            for (int i = 0; i < typedValues.size(); i++)
            {
                byte[] value = typedValues.get(i);
                if (i > 0 && Arrays.equals(value, typedValues.get(i - 1)))
                    continue;
                byte[] key = condition.addKey(prefix, value);
                if (cut != null && SegmentKeys.isCut(value))
                {
                    if (doubtful == null)
                        doubtful = new SegmentCondition(Kind.ANY_OF, path, work);
                    doubtful.keys.add(key);
                }
            }
        }
        condition.keys.sort(Arrays::compareUnsigned);
        if (doubtful != null)
        {
            doubtful.keys.sort(Arrays::compareUnsigned);
            cut.add(doubtful);
            condition.isExact = true;
        }
        return condition;
    }

    /** A sort compares the value at the path, never an element of an array there. */
    static SegmentCondition atRank(byte[] prefix, @Nullable byte[] value, boolean withUnordered)
    {
        if (value == null)
        {
            SegmentCondition absent = not(new SegmentCondition(Kind.EXISTS, prefix, null, null, List.of()));
            if (!withUnordered)
                return absent;
            SegmentCondition unordered = new SegmentCondition(Kind.ANY_OF, prefix, null, null, List.of());
            for (byte[] key : SortedKeys.UNORDERED)
                unordered.keys.add(SegmentKeys.key(prefix, key));
            return union(List.of(absent, unordered));
        }
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, prefix, null, null, List.of());
        condition.keys.add(SegmentKeys.key(prefix, value));
        return condition;
    }

    /**
     * The value at the path is null, whatever the elements of an array are.
     */
    public static SegmentCondition isNull(String path)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(SegmentKeys.ofValues(path), SegmentKeys.NULL);
        return condition;
    }

    /**
     * The value at the path is null, or an object or an array without members.
     */
    public static SegmentCondition isEmpty(String path)
    {
        SegmentCondition condition = isNull(path);
        condition.addKey(path, SegmentKeys.LENGTH, SegmentKeys.length(0));
        condition.addKey(path, SegmentKeys.EMPTY, new byte[0]);
        condition.needsWholeValue = true;
        return condition;
    }

    /**
     * An object or an array is at the path.
     */
    public static SegmentCondition isAnyContainer(String path)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(SegmentKeys.ofValues(path), SegmentKeys.OBJECT);
        condition.addKey(SegmentKeys.ofValues(path), SegmentKeys.ARRAY);
        return condition;
    }

    /**
     * An object is at the path, or an array with an element that is null, an object or an array. Other arrays have a value unless they are {@link #isEmpty empty}.
     */
    public static SegmentCondition isContainerWithoutSureValue(String path)
    {
        SegmentCondition condition = isContainerOfKind(path, JsonValue.Kind.OBJECT);
        for (byte kind : new byte[]{ SegmentKeys.NULL, SegmentKeys.OBJECT, SegmentKeys.ARRAY })
            condition.addKey(SegmentKeys.ofElements(path), kind);
        return condition;
    }

    /**
     * The value at the path equals this one, which is no object or array, whatever the elements of an array are.
     */
    private static SegmentCondition isWhole(String path, JsonValue value)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(SegmentKeys.ofValues(path), SegmentKeys.typedValue(value));
        return condition;
    }

    /**
     * The value at the path equals this object or array. There is no key for that, but its first members and the length of an array have some.
     *
     * @return conditions that all rows with the value match, and others may too
     */
    public static List<SegmentCondition> isContainer(String path, JsonValue container)
    {
        List<SegmentCondition> conditions = new ArrayList<>();
        if (SpecialNames.isReservedField(path))
            conditions.add(exists(path));
        else
            addMembers(path, container, MAX_LEVELS, conditions);
        for (SegmentCondition condition : conditions)
        {
            condition.isExact = false;
            condition.ofWholeValue();
        }
        return conditions;
    }

    /**
     * @param levels how many more to go down, as a filter can have a value that is too deep for the stack
     */
    private static void addMembers(String path, JsonValue container, int levels, List<SegmentCondition> conditions)
    {
        if (levels == 0)
        {
            conditions.add(isAnyContainer(path));
            return;
        }
        if (container.kind() == JsonValue.Kind.ARRAY)
        {
            ArrayValue array = (ArrayValue) container;
            conditions.add(hasLength(path, array.size()));
            for (int i = 0; i < array.size() && conditions.size() < MAX_MEMBERS; i++)
                addMember(ofElement(path, array.element(i)), array.element(i), levels - 1, conditions);
            return;
        }
        ObjectValue object = (ObjectValue) container;
        if (object.size() == 0)
            conditions.add(isEmptyObject(path));
        for (int i = 0; i < object.size() && conditions.size() < MAX_MEMBERS; i++)
            addMember(path + '.' + EscapedPaths.escape(object.name(i)), object.get(object.name(i)), levels - 1, conditions);
    }

    /**
     * @return the path of the keys for an element of the array at the path. Those for the values in it are only for elements at any position
     */
    private static String ofElement(String path, JsonValue element)
    {
        return (element.isContainer() ? EscapedPaths.withAnyPositions(path) : path) + ANY_ELEMENT;
    }

    private static void addMember(String path, JsonValue value, int levels, List<SegmentCondition> conditions)
    {
        if (value.isContainer())
            addMembers(path, value, levels, conditions);
        else
            conditions.add(isWhole(path, value));
    }

    private static SegmentCondition isEmptyObject(String path)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(path, SegmentKeys.EMPTY, new byte[0]);
        return condition;
    }

    /**
     * An object, or an array, is at the path.
     */
    public static SegmentCondition isContainerOfKind(String path, JsonValue.Kind kind)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(SegmentKeys.ofValues(path), kind == JsonValue.Kind.OBJECT ? SegmentKeys.OBJECT : SegmentKeys.ARRAY);
        return condition;
    }

    /**
     * An array is at the path.
     */
    private static SegmentCondition isArray(String path)
    {
        return isContainerOfKind(path, JsonValue.Kind.ARRAY);
    }

    /**
     * The value at the path or an element of the array at the path equals this one.
     *
     * @param work of the search that has the condition
     */
    public static SegmentCondition contains(String path, JsonValue value, @Nullable SearchLimit work)
    {
        if (!value.isContainer())
            return anyOf(path, value);
        return union(List.of(intersection(isContainer(path, value), work), hasElement(path, List.of(value), work, null)));
    }

    /**
     * An array of this length is at the path.
     */
    public static SegmentCondition hasLength(String path, int length)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(path, SegmentKeys.LENGTH, SegmentKeys.length(length));
        condition.needsWholeValue = true;
        return condition;
    }

    /**
     * An array with a length from one number to before the other is at the path.
     */
    public static SegmentCondition hasLength(String path, int from, int to, SearchLimit work)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ELEMENT_IN_RANGE,
                                                          SegmentKeys.prefix(path, SegmentKeys.VALUE),
                                                          SegmentKeys.key(path, SegmentKeys.LENGTH, SegmentKeys.length(from)),
                                                          SegmentKeys.key(path, SegmentKeys.LENGTH, SegmentKeys.length(to)),
                                                          null,
                                                          work,
                                                          Collections.emptyList());
        condition.needsWholeValue = true;
        return condition;
    }

    private byte[] addKey(String path, byte keyKind, byte[] typedValue)
    {
        return addKey(SegmentKeys.prefix(path, keyKind), typedValue);
    }

    private byte[] addKey(byte[] prefix, byte... typedValue)
    {
        byte[] key = SegmentKeys.key(prefix, typedValue);
        keys.add(key);
        isExact &= prefix[prefix.length - 1] == SegmentKeys.LENGTH || !SegmentKeys.isCut(typedValue);
        return key;
    }

    /**
     * The value at the path has the type of the bounds and is between them.
     *
     * @param from {@code null} for none, but one of the bounds has to be there
     */
    public static SegmentCondition range(String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo)
    {
        return range(path, from, includesFrom, to, includesTo, null);
    }

    /**
     * @param work of the search that has the condition
     */
    public static SegmentCondition range(String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo, @Nullable SearchLimit work)
    {
        return range(path, from, includesFrom, to, includesTo, work, null);
    }

    public static SegmentCondition range(String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo,
                                         @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        return range(path, SegmentKeys.ofValues(path), from, includesFrom, to, includesTo, work, cut);
    }

    /**
     * An element of the array at the path has the type of the bounds and is between them.
     *
     * @param from {@code null} for none, but one of the bounds has to be there
     * @param work of the search that has the condition
     */
    public static SegmentCondition elementInRange(String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo, @Nullable SearchLimit work)
    {
        return elementInRange(path, from, includesFrom, to, includesTo, work, null);
    }

    public static SegmentCondition elementInRange(String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo,
                                                  @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        return range(path, SegmentKeys.ofElements(path), from, includesFrom, to, includesTo, work, cut);
    }

    private static SegmentCondition range(String path, byte[] prefix, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo,
                                          @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        Kind kind = prefix[prefix.length - 1] == SegmentKeys.VALUE ? Kind.RANGE : Kind.ELEMENT_IN_RANGE;
        byte[] fromValue = from == null ? null : SegmentKeys.typedValue(from);
        byte[] toValue = to == null ? null : SegmentKeys.typedValue(to);
        // values on both sides of a cut bound have its key
        boolean isFromCut = from != null && SegmentKeys.isCut(fromValue);
        boolean isToCut = to != null && SegmentKeys.isCut(toValue);

        byte[] first = from != null ? SegmentKeys.key(prefix, fromValue) : SegmentKeys.key(prefix, toValue[0]);
        if (from != null && !includesFrom && !isFromCut)
            first = next(first);
        byte[] end;
        if (to != null)
        {
            end = SegmentKeys.key(prefix, toValue);
            if (includesTo || isToCut)
                end = next(end);
        }
        else if (from.kind() == JsonValue.Kind.NUMBER)
            // Numbers without a canonical value sort last and are outside every range.
            end = SegmentKeys.key(prefix, Encodings.numberSortKey(null));
        else
            end = SegmentKeys.key(prefix, (byte) (fromValue[0] + 1));
        SegmentCondition condition = new SegmentCondition(kind, SegmentKeys.prefix(path, SegmentKeys.VALUE), first, end, null, work, Collections.emptyList());
        if (cut == null)
            condition.isExact = !isFromCut && !isToCut;
        else if (isFromCut || isToCut)
        {
            SegmentCondition doubtful = new SegmentCondition(Kind.ANY_OF, path, work);
            if (isFromCut)
                doubtful.addKey(prefix, fromValue);
            if (isToCut && (!isFromCut || !Arrays.equals(fromValue, toValue)))
                doubtful.addKey(prefix, toValue);
            doubtful.keys.sort(Arrays::compareUnsigned);
            cut.add(doubtful);
        }
        return condition;
    }

    /**
     * A point at the path, or an element of the array there that is one, is in the area. The rows that match have a point in the box around it, or an array.
     *
     * @param work of the search that has the condition
     */
    public static SegmentCondition withinArea(String path, PointArea area, SearchLimit work)
    {
        String position = path + '.' + PointArea.COORDINATES;
        SegmentCondition condition = union(List.of(inBoxAround(area, path + '.' + PointArea.LONGITUDE, path + '.' + PointArea.LATITUDE, work),
                                                   // of the latitude the keys only tell that some number of the array is in the range
                                                   inBoxAround(area, position + FIRST_ELEMENT, position + ANY_ELEMENT, work),
                                                   isArray(path)));
        condition.isExact = false;
        return condition;
    }

    private static SegmentCondition inBoxAround(PointArea area, String longitudePath, String latitudePath, SearchLimit work)
    {
        SegmentCondition latitudes = between(latitudePath, area.south(), area.north(), work);
        if (area.hasAllLongitudes())
            return latitudes;
        List<SegmentCondition> longitudes = new ArrayList<>(area.longitudes().length);
        if (SegmentKeys.isOfAny(longitudePath) && longitudePath.endsWith(FIRST_ELEMENT))
            longitudePath = longitudePath.substring(0, longitudePath.length() - FIRST_ELEMENT.length()) + ANY_ELEMENT;
        for (double[] range : area.longitudes())
            longitudes.add(between(longitudePath, range[0], range[1], work));
        return intersection(List.of(latitudes, longitudes.size() == 1 ? longitudes.get(0) : union(longitudes)), work);
    }

    /**
     * The value at the path is a number from one bound to the other.
     */
    private static SegmentCondition between(String path, double from, double to, SearchLimit work)
    {
        byte[] prefix = SegmentKeys.ofValues(path);
        byte[] first = SegmentKeys.key(prefix, Encodings.numberSortKey(Numbers.canonical(from)));
        byte[] last = SegmentKeys.key(prefix, Encodings.numberSortKey(Numbers.canonical(to)));
        return new SegmentCondition(prefix[prefix.length - 1] == SegmentKeys.VALUE ? Kind.RANGE : Kind.ELEMENT_IN_RANGE, SegmentKeys.prefix(path, SegmentKeys.VALUE), first, next(last), null, work,
                                    Collections.emptyList());
    }

    /**
     * Adds the keys that a search of the segments looks up for the condition, if the other conditions leave enough rows.
     */
    void addLookups(List<byte[]> lookups, Collection<SegmentReader> segments)
    {
        switch (kind)
        {
            case ANY_OF:
                if (!areRowsIn(segments))
                    lookups.addAll(keys);
                break;
            case EXISTS:
                lookups.add(SegmentMatches.withKind(prefix, SegmentKeys.PATH));
                break;
            case RANGE:
                lookups.add(SegmentMatches.withKind(prefix, SegmentKeys.PATH));
                lookups.add(from);
                lookups.add(to);
                break;
            case ELEMENT_IN_RANGE:
                lookups.add(from);
                break;
            case PATTERN:
                lookups.addAll(grams);
                break;
            default:
                for (SegmentCondition member : members)
                    member.addLookups(lookups, segments);
        }
    }

    private boolean areRowsIn(Collection<SegmentReader> segments)
    {
        if (id() == null)
            return false;
        for (SegmentReader segment : segments)
        {
            if (!FilterCache.instance.has(segment.id(), id))
                return false;
        }
        return true;
    }

    /**
     * A string at the path, or an element of the array there, matches the pattern.
     *
     * @param hasGrams whether all segments have the {@link SegmentKeys#GRAM} keys of the path
     * @param work of the search that has the condition
     */
    public static SegmentCondition matching(String path, StringPattern pattern, boolean hasGrams, SearchLimit work)
    {
        if (pattern.isOneString())
        {
            SegmentCondition isString = new SegmentCondition(Kind.ANY_OF, path);
            byte[] typedValue = Encodings.stringSortKey(pattern.prefix(), SegmentKeys.MAX_STRING_BYTES);
            isString.addKey(SegmentKeys.ofValues(path), typedValue);
            isString.addKey(SegmentKeys.ofElements(path), typedValue);
            isString.keys.sort(Arrays::compareUnsigned);
            return isString;
        }
        // a pattern is for the values and the elements at one path of the keys
        if (SegmentKeys.isOfAny(path))
            return union(List.of(ofKeys(SegmentKeys.ofValues(path), path, pattern, hasGrams, work), ofKeys(SegmentKeys.ofElements(path), path, pattern, hasGrams, work)));
        return ofKeys(SegmentKeys.ofValues(path), path, pattern, hasGrams, work);
    }

    private static SegmentCondition ofKeys(byte[] prefix, String path, StringPattern pattern, boolean hasGrams, SearchLimit work)
    {
        prefix = SegmentMatches.withKind(prefix, SegmentKeys.VALUE);
        SegmentCondition condition = new SegmentCondition(Kind.PATTERN, prefix, null, null, pattern, work, Collections.emptyList());
        condition.isExact = false;
        condition.hasKnownDoubts = true;
        if (hasGrams && !pattern.isPrefix())
        {
            for (byte[] gram : pattern.grams())
                condition.grams.add(SegmentKeys.key(SegmentKeys.ofGrams(path), gram));
            condition.grams.sort(Arrays::compareUnsigned);
        }
        return condition;
    }

    /**
     * @return whether a search has to compare strings with a pattern
     */
    public boolean isPattern()
    {
        if (kind != Kind.UNION && kind != Kind.INTERSECTION)
            return kind == Kind.PATTERN;
        for (SegmentCondition member : members)
        {
            if (member.isPattern())
                return true;
        }
        return false;
    }

    /**
     * @return whether a search goes through lists of words
     */
    public boolean hasWords()
    {
        for (SegmentCondition member : members)
        {
            if (member.hasWords())
                return true;
        }
        return kind == Kind.TEXT;
    }

    /**
     * @return whether a search goes through all elements of a range or all words of a path
     */
    public boolean isLongWalk()
    {
        for (SegmentCondition member : members)
        {
            if (member.isLongWalk())
                return true;
        }
        return kind == Kind.ELEMENT_IN_RANGE || kind == Kind.TEXT && text.isLongWalk();
    }

    /**
     * @return about how many blocks of words the patterns are looked for in
     */
    long blocksOfPatterns(SegmentReader segment) throws IOException
    {
        if (kind == Kind.TEXT)
            return text.hasPatterns() ? segment.readText(segmentText -> segmentText.blocksOfPatterns(text)) : 0;
        long blocks = 0;
        for (SegmentCondition member : members)
            blocks += member.blocksOfPatterns(segment);
        return blocks;
    }

    /**
     * @return whether it is a pattern for strings with a start that a key has, whose keys are in one place
     */
    boolean isStartOfString()
    {
        return kind == Kind.PATTERN && pattern.isPrefix() && pattern.prefix().length <= SegmentKeys.MAX_STRING_BYTES;
    }

    /**
     * The strings of the path that begin with the {@link #prefix} of a pattern, whatever the elements of an array are.
     */
    SegmentCondition rangeOfStrings()
    {
        byte[] start = KeyPattern.start(pattern, prefix);
        return new SegmentCondition(Kind.RANGE, prefix, start, KeyPattern.end(start), null, work, Collections.emptyList());
    }

    /**
     * @return whether this and the other one are ranges on the same path, whose {@link #intersection} is a range too
     */
    public boolean canIntersect(SegmentCondition other)
    {
        return kind == Kind.RANGE && other.kind == Kind.RANGE && Arrays.equals(prefix, other.prefix);
    }

    public SegmentCondition intersection(SegmentCondition other)
    {
        // a document has one value at a path
        SegmentCondition condition = new SegmentCondition(Kind.RANGE,
                                                          prefix,
                                                          Arrays.compareUnsigned(from, other.from) > 0 ? from : other.from,
                                                          Arrays.compareUnsigned(to, other.to) < 0 ? to : other.to,
                                                          null,
                                                          work,
                                                          Collections.emptyList());
        condition.isExact = isExact && other.isExact;
        return condition;
    }

    public static SegmentCondition exists(String path)
    {
        // an element is only known to be there by its array
        if (SegmentKeys.isOfAny(path) && path.endsWith(ANY_ELEMENT))
            return isArray(path.substring(0, path.length() - ANY_ELEMENT.length())).notExact();
        return new SegmentCondition(Kind.EXISTS, path);
    }

    /**
     * The row has a valid document.
     */
    public static SegmentCondition isDocument()
    {
        return exists("");
    }

    /**
     * @return what equals that of another condition with the same rows, {@code null} if its rows aren't kept. A pattern keeps its own ones, and those of one value or path are a list
     * already
     */
    @Nullable
    HashCode id()
    {
        if (id == null)
            id = newId();
        return id == NO_ID ? null : id;
    }

    private HashCode newId()
    {
        byte[] words = text == null ? null : text.definition();
        // one value has a key for itself and one for an element of an array
        boolean isKept = kind == Kind.ANY_OF && keys.size() > 2 || kind == Kind.RANGE || kind == Kind.ELEMENT_IN_RANGE || kind == Kind.TEXT && words != null;
        if (!isKept)
            return NO_ID;
        Hasher hasher = Hashing.sha256().newHasher().putInt(kind.ordinal()).putInt(keys.size());
        for (byte[] part : Iterables.concat(Arrays.asList(prefix, from, to, words), keys))
        {
            hasher.putInt(part == null ? -1 : part.length);
            if (part != null)
                hasher.putBytes(part);
        }
        return hasher.hash();
    }

    /**
     * To be called once by each search for its conditions.
     */
    public void use()
    {
        if (id() != null)
            FilterCache.instance.use(id);
        else if (!grams.isEmpty())
            FilterCache.instance.use(PatternMatches.key(pattern, prefix));
        for (SegmentCondition member : members)
            member.use();
    }

    /**
     * @param rowCount of a segment
     * @return whether a search finds all rows there for the next ones, if the {@link FilterCache} doesn't have them
     */
    boolean areRowsWanted(int rowCount)
    {
        return id() != null && FilterCache.instance.isWanted(id, rowCount / Byte.SIZE);
    }

    /**
     * @return this condition in a segment whose rows are kept
     */
    SegmentCondition kept()
    {
        return new SegmentCondition(Kind.KEPT, prefix, null, null, Collections.emptyList());
    }

    /**
     * @return how many keys are looked up in a segment for it, about
     */
    public int lookups()
    {
        switch (kind)
        {
            case ANY_OF:
                return keys.size();
            case UNION:
            case INTERSECTION:
            case NOT:
                int lookups = 0;
                for (SegmentCondition member : members)
                    lookups += member.lookups();
                return lookups;
            case ROWS:
                return 0;
            default:
                return 1;
        }
    }

    /**
     * @return how many keys are looked up there now, as those of a condition whose rows the {@link FilterCache} has aren't
     */
    int lookupsIn(SegmentReader segment)
    {
        if (members.isEmpty())
            return id() != null && FilterCache.instance.has(segment.id(), id) ? 1 : lookups();
        int lookups = 0;
        for (SegmentCondition member : members)
            lookups += member.lookupsIn(segment);
        return lookups;
    }

    /**
     * For the choice whether to look up the keys at all.
     *
     * @param rowCount of a segment
     * @return as {@link #lookups}, where the keys of a condition whose rows are kept are looked up once for many searches and count as one
     */
    public int lookupsIn(int rowCount)
    {
        if (members.isEmpty())
            return areRowsWanted(rowCount) ? 1 : lookups();
        int lookups = 0;
        for (SegmentCondition member : members)
            lookups += member.lookupsIn(rowCount);
        return lookups;
    }

    /**
     * @return for a pattern with {@link #grams} the condition that a row has these, which other strings can have too; otherwise this one
     */
    public SegmentCondition withoutStrings()
    {
        return replaced(condition -> {
            if (condition.grams.isEmpty())
                return condition;
            SegmentCondition other = new SegmentCondition(condition.kind, condition.prefix, null, null, condition.pattern, condition.work, condition.members);
            other.isExact = false;
            other.isLeftToDocuments = true;
            other.grams.addAll(condition.grams);
            return other;
        });
    }

    /**
     * @return for a range at a path through arrays the condition that a row has the path; otherwise this one
     */
    public SegmentCondition withoutRangesInArrays()
    {
        return replaced(condition -> condition.isRangeInArrays() ? exists(SegmentKeys.path(condition.prefix)).notExact() : condition);
    }

    /**
     * @param texts the analyzed paths of the index
     * @return for a condition that a row doesn't have a value, or that depends on all elements of one, that it matches or something in its columns can have expired; otherwise this one
     */
    public SegmentCondition orExpired(@Nullable TextPaths texts, long nowInSec, SearchLimit limit)
    {
        return replaced(condition -> {
            Set<String> columns = condition.kind == Kind.NOT || condition.needsWholeValue ? condition.columns(texts) : null;
            return columns == null || columns.isEmpty() ? condition : union(List.of(condition, hasExpired(columns, nowInSec, limit))).notExact();
        });
    }

    /**
     * Something of one of the columns can have expired, before all of the part has.
     *
     * @param columns their paths
     */
    public static SegmentCondition hasExpired(Collection<String> columns, long nowInSec, SearchLimit limit)
    {
        List<SegmentCondition> any = new ArrayList<>(columns.size());
        for (String column : columns)
            any.add(expiredBefore(column, SegmentKeys.expiry(nowInSec + SegmentKeys.STEP), limit));
        return union(any);
    }

    /**
     * All of a part has expired.
     *
     * @param isSure whether it has for sure, otherwise it can expire soon
     */
    public static SegmentCondition isGone(long nowInSec, boolean isSure, SearchLimit limit)
    {
        return expiredBefore("", SegmentKeys.expiry(isSure ? nowInSec : nowInSec + SegmentKeys.STEP), limit);
    }

    /**
     * Something of one of the columns can have expired, or all of a part.
     *
     * @param columns their paths, or none
     */
    public static SegmentCondition canHaveExpired(Collection<String> columns, long nowInSec, SearchLimit limit)
    {
        SegmentCondition isGone = isGone(nowInSec, false, limit);
        return columns.isEmpty() ? isGone : union(List.of(hasExpired(columns, nowInSec, limit), isGone));
    }

    private static SegmentCondition expiredBefore(String path, byte[] end, SearchLimit limit)
    {
        return new SegmentCondition(Kind.ELEMENT_IN_RANGE,
                                    SegmentKeys.prefix(path, SegmentKeys.VALUE),
                                    SegmentKeys.key(path, SegmentKeys.DELETION, SegmentKeys.expiry(0)),
                                    SegmentKeys.key(path, SegmentKeys.DELETION, end),
                                    null,
                                    limit,
                                    Collections.emptyList());
    }

    /**
     * @param other gives another condition for one without members, or the same
     */
    private SegmentCondition replaced(UnaryOperator<SegmentCondition> other)
    {
        if (kind != Kind.UNION && kind != Kind.INTERSECTION)
        {
            SegmentCondition condition = other.apply(this);
            condition.needsWholeValue = needsWholeValue;
            return condition;
        }
        List<SegmentCondition> others = new ArrayList<>(members.size());
        for (SegmentCondition member : members)
            others.add(member.replaced(other));
        if (others.equals(members))
            return this;
        SegmentCondition condition = kind == Kind.UNION ? union(others) : intersection(others, work);
        condition.needsWholeValue = needsWholeValue;
        return condition.notExact();
    }

    boolean isRangeInArrays()
    {
        return kind == Kind.ELEMENT_IN_RANGE && SegmentKeys.kind(from) == SegmentKeys.ELEMENT && SegmentKeys.isOfAny(prefix);
    }

    boolean isLeftToDocuments()
    {
        return isLeftToDocuments;
    }

    public static SegmentCondition union(List<SegmentCondition> members)
    {
        return new SegmentCondition(Kind.UNION, null, null, null, members);
    }

    /**
     * @param members at least one
     * @param work of the search that has the condition
     */
    public static SegmentCondition intersection(List<SegmentCondition> members, SearchLimit work)
    {
        return members.size() == 1 ? members.get(0) : new SegmentCondition(Kind.INTERSECTION, null, null, null, null, work, members);
    }

    /**
     * @param condition an exact one
     */
    public static SegmentCondition not(SegmentCondition condition)
    {
        if (!condition.isExact)
            throw new IllegalArgumentException("The rows that match include wrong ones");
        return new SegmentCondition(Kind.NOT, null, null, null, Collections.singletonList(condition));
    }

    /**
     * The texts at some analyzed paths have the words.
     *
     * @param work of the search that has the condition
     */
    public static SegmentCondition text(TextQuery query, SearchLimit work)
    {
        return new SegmentCondition(query.isLongWalk() ? query.ofOneSearch() : query, work);
    }

    /**
     * Takes words apart that can be in the texts of several columns.
     *
     * @param texts the analyzed paths of the index
     * @param isWritten whether a write replaces all of a column
     * @return a condition made of others that are each on one word in one column, {@code null} if it is on one column or can't be told from these
     */
    @Nullable
    public SegmentCondition byColumns(@Nullable TextPaths texts, Predicate<String> isWritten)
    {
        if (text == null)
            return null;
        List<String> columns = new ArrayList<>(text.pathCount());
        for (int i = 0; i < text.pathCount(); i++)
            columns.add(column(texts.path(text.path(i))));
        List<List<TextQuery>> words = new HashSet<>(columns).size() < 2 ? null : text.byWordAndPart(columns);
        if (words == null)
            return null;
        List<SegmentCondition> all = new ArrayList<>(words.size());
        for (List<TextQuery> word : words)
        {
            List<SegmentCondition> any = new ArrayList<>(word.size());
            for (TextQuery inColumn : word)
            {
                SegmentCondition condition = text(inColumn, work);
                condition.isExact = isExact;
                condition.needsWholeValue = needsWholeValue && !isWritten.test(column(texts.path(inColumn.path(0))));
                any.add(condition);
            }
            all.add(union(any));
        }
        return text.isAll() ? intersection(all, work) : union(all);
    }

    private static byte[] next(byte[] key)
    {
        return Arrays.copyOf(key, key.length + 1);
    }

}
