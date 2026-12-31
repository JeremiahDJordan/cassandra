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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.Numbers;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.SearchLimit;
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
        ROWS
    }

    /** A pattern walks fewer keys the fewer rows the others leave, and a long walk costs the same for any number of rows. */
    public static final Comparator<SegmentCondition> CHEAPEST_FIRST = Comparator.comparing(SegmentCondition::isPattern).thenComparing(SegmentCondition::isLongWalk)
                                                                                .thenComparingInt(SegmentCondition::lookups);

    /** How many members of an object or an array are looked for. */
    private static final int MAX_MEMBERS = 8;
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
    /** Whether it is about the whole value at a path, of which a segment can have a part. */
    private boolean needsWholeValue;
    private boolean isExact = true;
    /** A search can leave a condition to the documents in just one of its segments. */
    boolean wasSkipped;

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
        return copy;
    }

    public boolean isUnion()
    {
        return kind == Kind.UNION;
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
        for (SegmentCondition member : members)
            isExact &= member.isExact;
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
     * @return whether no other rows than the right ones match
     */
    public boolean isExact()
    {
        return isExact && !wasSkipped;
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
        // the keys of the values come before those of the elements
        return anyOf(path, values, new byte[]{ SegmentKeys.VALUE, SegmentKeys.ELEMENT }, work, cut);
    }

    /**
     * An element of the array at the path equals one of the values.
     */
    public static SegmentCondition hasElement(String path, List<JsonValue> values, @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        SegmentCondition condition = anyOf(path, values, new byte[]{ SegmentKeys.ELEMENT }, work, cut);
        for (JsonValue value : values)
            condition.needsWholeValue |= value.isContainer();
        return condition;
    }

    private static SegmentCondition anyOf(String path, List<JsonValue> values, byte[] keyKinds, @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path, work);
        List<byte[]> typedValues = new ArrayList<>(values.size());
        for (JsonValue value : values)
            typedValues.add(SegmentKeys.elementValue(value));
        typedValues.sort(Arrays::compareUnsigned);
        SegmentCondition doubtful = null;
        for (byte keyKind : keyKinds)
        {
            for (int i = 0; i < typedValues.size(); i++)
            {
                byte[] value = typedValues.get(i);
                if (i > 0 && Arrays.equals(value, typedValues.get(i - 1)))
                    continue;
                byte[] key = condition.addKey(path, keyKind, value);
                if (cut != null && SegmentKeys.isCut(value))
                {
                    if (doubtful == null)
                        doubtful = new SegmentCondition(Kind.ANY_OF, path, work);
                    doubtful.keys.add(key);
                }
            }
        }
        if (doubtful != null)
        {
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
        condition.addKey(path, SegmentKeys.VALUE, new byte[]{ SegmentKeys.NULL });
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
        condition.addKey(path, SegmentKeys.VALUE, new byte[]{ SegmentKeys.OBJECT });
        condition.addKey(path, SegmentKeys.VALUE, new byte[]{ SegmentKeys.ARRAY });
        return condition;
    }

    /**
     * The value at the path equals this one, which is no object or array, whatever the elements of an array are.
     */
    private static SegmentCondition isWhole(String path, JsonValue value)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(path, SegmentKeys.VALUE, SegmentKeys.typedValue(value));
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
            conditions.add(exists(path));
            return;
        }
        if (container.kind() == JsonValue.Kind.ARRAY)
        {
            ArrayValue array = (ArrayValue) container;
            conditions.add(hasLength(path, array.size()));
            for (int i = 0; i < array.size() && conditions.size() < MAX_MEMBERS; i++)
                addMember(path + '.' + i, array.element(i), levels - 1, conditions);
            return;
        }
        ObjectValue object = (ObjectValue) container;
        if (object.size() == 0)
            conditions.add(isEmptyObject(path));
        for (int i = 0; i < object.size() && conditions.size() < MAX_MEMBERS; i++)
            addMember(path + '.' + EscapedPaths.escape(object.name(i)), object.get(object.name(i)), levels - 1, conditions);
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
     * An array is at the path.
     */
    private static SegmentCondition isArray(String path)
    {
        SegmentCondition condition = new SegmentCondition(Kind.ANY_OF, path);
        condition.addKey(path, SegmentKeys.VALUE, new byte[]{ SegmentKeys.ARRAY });
        return condition;
    }

    /**
     * The value at the path or an element of the array at the path equals this one.
     */
    public static SegmentCondition contains(String path, JsonValue value)
    {
        if (!value.isContainer())
            return anyOf(path, value);
        SegmentCondition element = new SegmentCondition(Kind.ANY_OF, path);
        element.addKey(path, SegmentKeys.ELEMENT, SegmentKeys.elementValue(value));
        element.needsWholeValue = true;
        return union(List.of(isContainer(path, value).get(0), element));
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
        byte[] key = SegmentKeys.key(path, keyKind, typedValue);
        keys.add(key);
        isExact &= keyKind == SegmentKeys.LENGTH || !SegmentKeys.isCut(typedValue);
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
        return range(Kind.RANGE, path, from, includesFrom, to, includesTo, work, cut);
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
        return range(Kind.ELEMENT_IN_RANGE, path, from, includesFrom, to, includesTo, work, cut);
    }

    private static SegmentCondition range(Kind kind, String path, @Nullable JsonValue from, boolean includesFrom, @Nullable JsonValue to, boolean includesTo,
                                          @Nullable SearchLimit work, @Nullable List<SegmentCondition> cut)
    {
        byte keyKind = kind == Kind.RANGE ? SegmentKeys.VALUE : SegmentKeys.ELEMENT;
        byte[] fromValue = from == null ? null : SegmentKeys.typedValue(from);
        byte[] toValue = to == null ? null : SegmentKeys.typedValue(to);
        // values on both sides of a cut bound have its key
        boolean isFromCut = from != null && SegmentKeys.isCut(fromValue);
        boolean isToCut = to != null && SegmentKeys.isCut(toValue);

        byte[] first = from != null ? SegmentKeys.key(path, keyKind, fromValue) : ofType(path, keyKind, toValue[0]);
        if (from != null && !includesFrom && !isFromCut)
            first = next(first);
        byte[] end;
        if (to != null)
        {
            end = SegmentKeys.key(path, keyKind, toValue);
            if (includesTo || isToCut)
                end = next(end);
        }
        else if (from.kind() == JsonValue.Kind.NUMBER)
            // Numbers without a canonical value sort last and are outside every range.
            end = SegmentKeys.key(path, keyKind, Encodings.numberSortKey(null));
        else
            end = ofType(path, keyKind, (byte) (fromValue[0] + 1));
        SegmentCondition condition = new SegmentCondition(kind, SegmentKeys.prefix(path, SegmentKeys.VALUE), first, end, null, work, Collections.emptyList());
        if (cut == null)
            condition.isExact = !isFromCut && !isToCut;
        else if (isFromCut || isToCut)
        {
            SegmentCondition doubtful = new SegmentCondition(Kind.ANY_OF, path, work);
            if (isFromCut)
                doubtful.addKey(path, keyKind, fromValue);
            if (isToCut && (!isFromCut || !Arrays.equals(fromValue, toValue)))
                doubtful.addKey(path, keyKind, toValue);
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
                                                   inBoxAround(area, position + ".0", position + ".1", work),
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
        for (double[] range : area.longitudes())
            longitudes.add(between(longitudePath, range[0], range[1], work));
        return intersection(List.of(latitudes, longitudes.size() == 1 ? longitudes.get(0) : union(longitudes)), work);
    }

    /**
     * The value at the path is a number from one bound to the other.
     */
    private static SegmentCondition between(String path, double from, double to, SearchLimit work)
    {
        byte[] first = SegmentKeys.key(path, SegmentKeys.VALUE, Encodings.numberSortKey(Numbers.canonical(from)));
        byte[] last = SegmentKeys.key(path, SegmentKeys.VALUE, Encodings.numberSortKey(Numbers.canonical(to)));
        return new SegmentCondition(Kind.RANGE, SegmentKeys.prefix(path, SegmentKeys.VALUE), first, next(last), null, work, Collections.emptyList());
    }

    /**
     * Adds the keys that a search looks up for the condition, if the other conditions leave enough rows.
     */
    void addLookups(List<byte[]> lookups)
    {
        switch (kind)
        {
            case ANY_OF:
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
                    member.addLookups(lookups);
        }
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
            isString.addKey(path, SegmentKeys.VALUE, typedValue);
            isString.addKey(path, SegmentKeys.ELEMENT, typedValue);
            return isString;
        }
        SegmentCondition condition = new SegmentCondition(Kind.PATTERN, SegmentKeys.prefix(path, SegmentKeys.VALUE), null, null, pattern, work, Collections.emptyList());
        condition.isExact = false;
        if (hasGrams && !pattern.isPrefix())
        {
            for (byte[] gram : pattern.grams())
                condition.grams.add(SegmentKeys.key(path, SegmentKeys.GRAM, gram));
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
    boolean hasWords()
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
    boolean isLongWalk()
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

    boolean hasRange()
    {
        for (SegmentCondition member : members)
        {
            if (member.hasRange())
                return true;
        }
        return kind == Kind.RANGE;
    }

    /**
     * @return whether the rows are those of some keys, or in some of such lists, or in all of them
     */
    boolean hasOnlyKeys()
    {
        for (SegmentCondition member : members)
        {
            if (!member.hasOnlyKeys())
                return false;
        }
        return kind == Kind.ANY_OF || kind == Kind.EXISTS || kind == Kind.UNION || kind == Kind.INTERSECTION;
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
     * @return for a pattern with {@link #grams} the condition that a row has these, which other strings can have too; otherwise this one
     */
    public SegmentCondition withoutStrings()
    {
        if (grams.isEmpty())
            return this;
        SegmentCondition condition = new SegmentCondition(kind, prefix, null, null, pattern, work, members);
        condition.isExact = false;
        condition.isLeftToDocuments = true;
        condition.grams.addAll(grams);
        return condition;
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
        return new SegmentCondition(query, work);
    }

    private static byte[] next(byte[] key)
    {
        return Arrays.copyOf(key, key.length + 1);
    }

    private static byte[] ofType(String path, byte keyKind, byte type)
    {
        return SegmentKeys.key(path, keyKind, new byte[]{ type });
    }
}
