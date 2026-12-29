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

import javax.annotation.Nullable;

/**
 * The tree of a valid JSON document, and what the parser repaired to build it.
 */
public final class ParsedDocument
{
    private final JsonValue.ObjectValue root;
    @Nullable
    private final String duplicateMember;
    @Nullable
    private final String loneSurrogate;

    ParsedDocument(JsonValue.ObjectValue root, @Nullable String duplicateMember, @Nullable String loneSurrogate)
    {
        this.root = root;
        this.duplicateMember = duplicateMember;
        this.loneSurrogate = loneSurrogate;
    }

    /**
     * @param root made without a text, so that nothing had to be repaired
     */
    public static ParsedDocument of(JsonValue.ObjectValue root)
    {
        return new ParsedDocument(root, null, null);
    }

    public JsonValue.ObjectValue root()
    {
        return root;
    }

    /**
     * @return the escaped path of the first member whose name occurred before in the same object, or {@code null}
     */
    @Nullable
    public String duplicateMember()
    {
        return duplicateMember;
    }

    /**
     * @return the escaped path of the first string in which a lone surrogate was replaced, or {@code null}
     */
    @Nullable
    public String loneSurrogate()
    {
        return loneSurrogate;
    }
}
