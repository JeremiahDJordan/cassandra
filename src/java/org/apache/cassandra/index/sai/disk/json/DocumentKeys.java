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

import java.nio.ByteBuffer;
import java.util.Set;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentWalk;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.index.json.pattern.Grams;

/**
 * The {@link SegmentKeys} of a document. A key can come twice, when an array has equal elements, but not one for patterns.
 */
public final class DocumentKeys implements DocumentWalk.Visitor
{
    private static final byte[] NONE = new byte[0];
    private static final FastThreadLocal<byte[]> KEY = new FastThreadLocal<>();
    private final PreparedDocument document;
    private final Set<String> patternPaths;
    private byte[] key;
    private byte[] typed;
    private boolean isWhole;
    private JsonValue root;

    DocumentKeys(PreparedDocument document, Set<String> patternPaths)
    {
        this.document = document;
        this.patternPaths = patternPaths;
    }

    /**
     * @return whether the text is a valid document; no key is passed on if not
     */
    boolean read(ByteBuffer json, @Nullable ParsedDocument parsed)
    {
        key = KEY.get();
        if (key == null)
            key = new byte[256];
        else
            KEY.set(null);
        try
        {
            isWhole = parsed == null ? DocumentWalk.walk(json, DocumentLimits.INDEX, this)
                                     : DocumentWalk.walk(parsed, DocumentLimits.INDEX, this);
        }
        catch (InvalidJsonException e)
        {
            // thrown before the first value is visited
            return false;
        }
        // after the pieces for patterns, so that the words of paths with sources are counted last
        document.addTexts(root);
        add("", SegmentKeys.VALUE, NONE);
        if (!isWhole)
            add("", SegmentKeys.NOT_WHOLE, NONE);
        KEY.set(key);
        return true;
    }

    /**
     * @return whether the last document had a key for each of its values; one over a limit hasn't
     */
    boolean isWhole()
    {
        return isWhole;
    }

    @Override
    public void onDocument(ParsedDocument document)
    {
        root = document.root();
    }

    @Override
    public void onExistence(ValuePath path, JsonValue value)
    {
        String single = path.isInArray() ? path.ofFirst() : path.escaped();
        if (single != null)
            add(single, SegmentKeys.VALUE, SegmentKeys.typedValue(value));
        if (path.isInArray() && !path.isElement())
            add(path.ofAny(), SegmentKeys.VALUE, NONE);
    }

    @Override
    public void onValue(ValuePath path, JsonValue value)
    {
        typed = SegmentKeys.typedValue(value);
        String single = path.isInArray() ? path.ofFirst() : path.escaped();
        if (single != null)
        {
            add(single, SegmentKeys.VALUE, typed);
            addSize(single, value);
        }
        if (path.isInArray())
        {
            // the elements of an array that isn't in another one are at the path of the array
            boolean isAtArray = path.isElement() && !path.parent().isInArray();
            String any = isAtArray && !value.isContainer() ? null : path.ofAny();
            if (!isAtArray)
                add(any, SegmentKeys.ELEMENT, typed);
            if (!path.isElement())
                add(any, SegmentKeys.VALUE, NONE);
            if (value.isContainer())
                addSize(any, value);
        }
        addGrams(path, value);
    }

    private void addSize(String path, JsonValue value)
    {
        if (value.kind() == Kind.ARRAY)
            add(path, SegmentKeys.LENGTH, SegmentKeys.length(((ArrayValue) value).size()));
        else if (value.kind() == Kind.OBJECT && ((ObjectValue) value).size() == 0)
            add(path, SegmentKeys.EMPTY, NONE);
    }

    @Override
    public void onElement(ValuePath arrayPath, JsonValue element)
    {
        // onValue immediately precedes onElement
        String single = arrayPath.isInArray() ? arrayPath.ofFirst() : arrayPath.escaped();
        if (single != null)
            add(single, SegmentKeys.ELEMENT, typed);
    }

    private void addGrams(ValuePath valuePath, JsonValue value)
    {
        if (patternPaths.isEmpty() || !(value instanceof TextValue) || !patternPaths.contains(valuePath.ofNames()))
            return;
        String path = valuePath.ofNames();
        int start = prefix(path, SegmentKeys.GRAM, Grams.MAX_BYTES);
        Grams.of(((TextValue) value).text(), key, start, end -> document.addOnce(path, key, start, end));
    }

    private int prefix(String path, byte kind, int length)
    {
        int capacity = 3 * path.length() + 3 + length;
        if (key.length < capacity)
            key = new byte[capacity];
        int end = SegmentKeys.writePath(path, key);
        key[end] = SegmentKeys.END_OF_PATH;
        key[end + 1] = kind;
        return end + 2;
    }

    private void add(String path, byte kind, byte[] value)
    {
        int start = prefix(path, kind, value.length);
        if (kind == SegmentKeys.VALUE)
        {
            key[start - 1] = SegmentKeys.PATH;
            document.add(key, start);
            key[start - 1] = kind;
        }
        System.arraycopy(value, 0, key, start, value.length);
        document.add(key, start + value.length);
    }
}
