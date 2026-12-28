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

/**
 * Keeps the escaped path of what the walk visits, in order.
 */
class RecordingVisitor implements DocumentWalk.Visitor
{
    /** {@code null} when the text was not parsed. */
    ParsedDocument document;
    /** Every value visited. */
    final List<String> visited = new ArrayList<>();
    /** Those of which only the existence is indexed. */
    final List<String> existence = new ArrayList<>();
    /** The array of every element passed. */
    final List<String> arraysOfElements = new ArrayList<>();

    @Override
    public void onDocument(ParsedDocument document)
    {
        this.document = document;
    }

    @Override
    public void onValue(ValuePath path, JsonValue value)
    {
        visited.add(path.escaped());
    }

    @Override
    public void onExistence(ValuePath path, JsonValue value)
    {
        visited.add(path.escaped());
        existence.add(path.escaped());
    }

    @Override
    public void onElement(ValuePath arrayPath, JsonValue element)
    {
        arraysOfElements.add(arrayPath.escaped());
    }
}
