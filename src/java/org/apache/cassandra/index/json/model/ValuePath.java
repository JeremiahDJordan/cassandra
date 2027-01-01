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

package org.apache.cassandra.index.json.model;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

/**
 * The path of a value of a document, from the root.
 */
public final class ValuePath
{
    /** Into an array. */
    private static final int BYTES_OF_STEP = 3;
    public static final ValuePath ROOT = new ValuePath(null, "", -1, 0, 0, 0);

    @Nullable
    private final ValuePath parent;
    @Nullable
    private final String name;
    private final int position;
    private final int names;
    private final int length;
    private final int bytes;
    private String escaped;
    private String ofAny;
    @Nullable
    private String ofFirst;
    private String ofNames;

    private ValuePath(@Nullable ValuePath parent,
                      @Nullable String name,
                      int position,
                      int names,
                      int length,
                      int bytes)
    {
        this.parent = parent;
        this.name = name;
        this.position = position;
        this.names = names;
        this.length = length;
        this.bytes = bytes;
    }

    public ValuePath member(String name)
    {
        return new ValuePath(this, name, -1, names + 1, lengthWith(name), bytes + (names > 0 ? 1 : 0) + Utf8.length(name, Integer.MAX_VALUE));
    }

    public ValuePath element(int position)
    {
        return new ValuePath(this, null, position, names, length, bytes + BYTES_OF_STEP);
    }

    /**
     * @return the length of the path of a member of this value: the characters of the member names, without escapes,
     * and one dot between two names. Array positions do not count.
     */
    int lengthWith(String name)
    {
        return length + (names > 0 ? 1 : 0) + name.length();
    }

    /**
     * @return how many bytes an index needs for the path of this value in a key
     */
    int bytes()
    {
        return bytes;
    }

    @Nullable
    public ValuePath parent()
    {
        return parent;
    }

    /**
     * @return the member name or the array position, without escapes; empty for the root
     */
    public String segment()
    {
        return isElement() ? Integer.toString(position) : name;
    }

    public boolean isRoot()
    {
        return parent == null;
    }

    /**
     * @return whether the value is an element of an array
     */
    public boolean isElement()
    {
        return position >= 0;
    }

    /**
     * @return whether the text of the path is empty: the path of the root, and also of its member with an empty name
     */
    public boolean isEmpty()
    {
        return isRoot() || (parent.isRoot() && name.isEmpty());
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String escaped()
    {
        if (escaped != null)
            return escaped;
        // the walk of a document asks for the path of each value, from the root down
        if (!isRoot() && (parent.isRoot() || parent.escaped != null))
        {
            String last = isElement() ? segment() : EscapedPaths.escape(name);
            escaped = parent.isRoot() ? last : parent.escaped + '.' + last;
            return escaped;
        }

        // not recursive: a text can have more levels than the stack of a thread allows
        List<ValuePath> values = new ArrayList<>();
        ValuePath value = this;
        for (; !value.isRoot() && value.escaped == null; value = value.parent)
            values.add(value);
        StringBuilder path = new StringBuilder(value.isRoot() ? "" : value.escaped);
        for (int i = values.size() - 1; i >= 0; i--)
        {
            value = values.get(i);
            if (!value.parent.isRoot())
                path.append('.');
            path.append(value.isElement() ? value.segment() : EscapedPaths.escape(value.name));
        }
        escaped = path.toString();
        return escaped;
    }

    /**
     * @return whether the value is in an array, at any depth
     */
    public boolean isInArray()
    {
        return !isRoot() && (isElement() || parent.isInArray());
    }

    /**
     * @return the path in the form of {@link EscapedPaths} that this value has in common with those at the same names in all elements of the arrays on the way
     */
    public String ofAny()
    {
        if (ofAny == null)
            ofAny = isRoot() ? "" : step(parent.ofAny(), isElement() ? EscapedPaths.ANY : name);
        return ofAny;
    }

    /**
     * @return the path in the form of {@link EscapedPaths}, which addresses only this value, or {@code null} if it isn't in the first element of each array on the way
     */
    @Nullable
    public String ofFirst()
    {
        if (ofFirst != null || position > 0)
            return ofFirst;
        if (isRoot())
            return "";
        String ofParent = parent.ofFirst();
        ofFirst = ofParent == null ? null : step(ofParent, isElement() ? EscapedPaths.position(0) : name);
        return ofFirst;
    }

    /**
     * @return the path in the form of {@link EscapedPaths} without the positions in arrays
     */
    public String ofNames()
    {
        if (ofNames == null)
            ofNames = isRoot() ? "" : isElement() ? parent.ofNames() : step(parent.ofNames(), name);
        return ofNames;
    }

    private String step(String ofParent, String segment)
    {
        String last = EscapedPaths.escape(segment);
        return parent.isRoot() ? last : ofParent + '.' + last;
    }

    @Override
    public String toString()
    {
        return escaped();
    }
}
