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
 * Decides whether the index accepts a document. The answer depends on the arguments only.
 * <p>
 * Recursion depth is bounded by {@link DocumentLimits#maxDepth}.
 */
public final class DocumentValidator
{
    private final DocumentLimits limits;
    private int members;
    private int visitedValues;
    private long bytesOfPaths;

    private DocumentValidator(DocumentLimits limits)
    {
        this.limits = limits;
    }

    /**
     * @param utf8 the text to store
     * @throws InvalidJsonException if the document is not valid JSON, exceeds a limit or breaks a rule of the index
     */
    public static ParsedDocument validate(ByteBuffer utf8, DocumentLimits limits)
    throws InvalidJsonException
    {
        if (limits.isTooLarge(utf8))
            throw new InvalidJsonException("The document has " + utf8.remaining() + " bytes, more than " +
                                           limits.maxDocumentBytes);

        ParsedDocument document = DocumentParser.parse(utf8, limits.maxNumberLength, limits.maxParsedValues);
        if (document.duplicateMember() != null)
            throw InvalidJsonException.at(document.duplicateMember(), "Duplicate member name");
        if (document.loneSurrogate() != null)
            throw InvalidJsonException.at(document.loneSurrogate(), "String with a lone surrogate");
        new DocumentValidator(limits).contents(ValuePath.ROOT, document.root(), 1);
        return document;
    }

    private void contents(ValuePath path, JsonValue container, int depth) throws InvalidJsonException
    {
        if (container.kind() == Kind.ARRAY)
        {
            if (container.size() > limits.maxArrayElements)
                throw InvalidJsonException.at(path.escaped(), "Array of " + container.size() + " elements, more than " +
                                                              limits.maxArrayElements);
            ArrayValue array = (ArrayValue) container;
            for (int i = 0; i < array.size(); i++)
                visit(path.element(i), array.element(i), depth + 1, false);
            return;
        }

        ObjectValue object = (ObjectValue) container;
        for (int i = 0; i < object.size(); i++)
        {
            String name = object.name(i);
            members++;
            if (members > limits.maxMembers)
                throw new InvalidJsonException("The document has more than " + limits.maxMembers + " object members");
            boolean reserved = path.isRoot() && SpecialNames.isReservedField(name);
            if (!reserved)
                checkName(path, object, name);
            if (path.lengthWith(name) > limits.maxPathLength)
                throw InvalidJsonException.at(path.escaped(), "Member whose path has more than " + limits.maxPathLength +
                                                              " characters");
            visit(path.member(name), object.value(i), depth + 1, reserved);
        }
    }

    private void visit(ValuePath path, JsonValue value, int depth, boolean isReserved) throws InvalidJsonException
    {
        if (!isReserved)
            checkNumber(path, value);
        boolean isContainer = value.isContainer() && !isReserved;
        if (isContainer && depth > limits.maxDepth)
            throw InvalidJsonException.at(path.escaped(), "More than " + limits.maxDepth + " nested containers");
        if (!path.isEmpty())
        {
            if (visitedValues >= limits.maxIndexedValues)
                throw new InvalidJsonException("The document has more than " + limits.maxIndexedValues + " values to index");
            visitedValues++;
            bytesOfPaths += path.bytes();
            if (bytesOfPaths > DocumentLimits.MAX_BYTES_OF_PATHS)
                throw new InvalidJsonException("The paths of the values of the document take more than " + DocumentLimits.MAX_BYTES_OF_PATHS + " bytes together");
        }
        if (isContainer)
            contents(path, value, depth);
    }

    private static void checkName(ValuePath path, ObjectValue object, String name) throws InvalidJsonException
    {
        if (!name.startsWith("$"))
            return;
        if (object.size() == 1 && !path.isRoot() && SpecialNames.isExtendedValue(name))
            throw InvalidJsonException.at(path.escaped(), "Invalid value for " + name + (name.equals(SpecialNames.DATE) ? ", which takes whole milliseconds since 1970 as in {\"$date\": 1762768800000}," : ""));
        throw InvalidJsonException.at(path.escaped(), "Member name that starts with $");
    }

    private void checkNumber(ValuePath path, JsonValue value) throws InvalidJsonException
    {
        if (value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null)
            throw InvalidJsonException.at(path.escaped(), "Number out of range, or with more than " +
                                                          limits.maxNumberLength + " characters");
    }
}
