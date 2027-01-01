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

import java.nio.ByteBuffer;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

/**
 * Finds the values of a document to index, within the limits, and whether anything was left out. A document that was
 * not validated may be over the limits.
 * <p>
 * Recursion depth is bounded by {@link DocumentLimits#maxDepth}.
 */
public final class DocumentWalk
{
    /**
     * Receives the values, each one once, a container before what it contains.
     */
    public interface Visitor
    {
        /**
         * Called first, and only when the text was parsed.
         */
        void onDocument(ParsedDocument document);

        /**
         * A value that has fields of its own.
         */
        void onValue(ValuePath path, JsonValue value);

        /**
         * A value of which only the existence is indexed: a reserved field, a {@code $binary} or an unrepresentable
         * number.
         */
        void onExistence(ValuePath path, JsonValue value);

        /**
         * The value is an element of the array; it is passed to {@link #onValue} too.
         */
        void onElement(ValuePath arrayPath, JsonValue element);
    }

    private final DocumentLimits limits;
    private final Visitor visitor;
    private boolean isWhole = true;
    private long bytesOfPaths;

    private DocumentWalk(DocumentLimits limits, Visitor visitor)
    {
        this.limits = limits;
        this.visitor = visitor;
    }

    /**
     * Parses the text and visits its values. A text that is over {@link DocumentLimits#maxDocumentBytes} or
     * {@link DocumentLimits#maxParsedValues} is not parsed, or not to the end: the visitor is not called, and it is not
     * known whether the text is valid.
     *
     * @param utf8 the stored text
     * @return {@code true} when every value of the document was visited within the limits, {@code false} if anything was left out
     * @throws InvalidJsonException if the text is not a valid document
     */
    public static boolean walk(ByteBuffer utf8,
                               DocumentLimits limits,
                               Visitor visitor) throws InvalidJsonException
    {
        if (limits.isTooLarge(utf8))
            return false;

        ParsedDocument document;
        try
        {
            document = DocumentParser.parse(utf8, limits.maxNumberLength, limits.maxParsedValues);
        }
        catch (TooManyValuesException e)
        {
            return false;
        }

        return walk(document, limits, visitor);
    }

    public static boolean walk(ParsedDocument document, DocumentLimits limits, Visitor visitor)
    {
        visitor.onDocument(document);
        DocumentWalk walk = new DocumentWalk(limits, visitor);
        walk.contents(ValuePath.ROOT, document.root(), 1);
        return walk.isWhole;
    }

    private void contents(ValuePath path, JsonValue container, int depth)
    {
        if (container.kind() == Kind.ARRAY)
        {
            ArrayValue array = (ArrayValue) container;
            for (int i = 0; i < array.size(); i++)
                visit(path.element(i), array.element(i), depth + 1, false);
            return;
        }

        ObjectValue object = (ObjectValue) container;
        for (int i = 0; i < object.size(); i++)
        {
            String name = object.name(i);
            if (path.lengthWith(name) > limits.maxPathLength)
            {
                isWhole = false;
                continue;
            }
            boolean reserved = path.isRoot() && SpecialNames.isReservedField(name);
            visit(path.member(name), object.value(i), depth + 1, reserved);
        }
    }

    private void visit(ValuePath path, JsonValue value, int depth, boolean isReserved)
    {
        boolean isContainer = value.isContainer() && !isReserved;
        boolean isDeep = isContainer && depth > limits.maxDepth;
        if (isDeep && value.size() > 0)
            isWhole = false;
        if (!path.isEmpty())
        {
            bytesOfPaths += path.bytes();
            if (bytesOfPaths > DocumentLimits.MAX_BYTES_OF_PATHS)
            {
                isWhole = false;
                return;
            }
            if (isReserved || value.kind() == Kind.BINARY || isUnrepresentable(value))
            {
                visitor.onExistence(path, value);
                return;
            }
            visitor.onValue(path, value);
            if (path.isElement() && !path.parent().isEmpty())
                visitor.onElement(path.parent(), value);
        }
        if (isContainer && !isDeep)
            contents(path, value, depth);
    }

    private static boolean isUnrepresentable(JsonValue value)
    {
        return value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null;
    }
}
