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
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentValidatorTest.LimitsBuilder;

import static org.assertj.core.api.Assertions.assertThat;

public class DocumentWalkTest
{
    private final LimitsBuilder limits = DocumentValidatorTest.limits();
    private RecordingVisitor visitor;

    @Test
    public void testDocumentOrderDepthFirst() throws Exception
    {
        assertThat(walk("{\"b\":{\"d\":[1,[2],{\"x\":3}],\"c\":null},\"a.a\":\"s\"}")).isTrue();
        assertThat(visitor.visited).containsExactly("b", "b.d", "b.d.0", "b.d.1", "b.d.1.0", "b.d.2", "b.d.2.x", "b.c",
                                                    "a&.a");
        assertThat(visitor.arraysOfElements).containsExactly("b.d", "b.d", "b.d.1", "b.d");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testEmptyDocumentAndContainers() throws Exception
    {
        assertThat(walk("{}")).isTrue();
        assertThat(visitor.visited).isEmpty();
        assertThat(walk("{\"a\":[],\"b\":{}}")).isTrue();
        assertThat(visitor.visited).containsExactly("a", "b");
    }

    @Test
    public void testExtendedValueIsALeaf() throws Exception
    {
        assertThat(walk("{\"a\":{\"$date\":5},\"b\":[{\"$uuid\":\"00000000-0000-0000-0000-000000000000\"}]}")).isTrue();
        assertThat(visitor.visited).containsExactly("a", "b", "b.0");
        assertThat(visitor.arraysOfElements).containsExactly("b");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testExtendedValueAsTheRoot() throws Exception
    {
        assertThat(walk("{\"$date\":5}")).isTrue();
        assertThat(visitor.visited).containsExactly("$date");
        assertThat(walk("{\"$binary\":\"QQ==\"}")).isTrue();
        assertThat(visitor.visited).containsExactly("$binary");
        assertThat(visitor.existence).isEmpty();
    }

    @Test
    public void testInvalidExtendedValueIsAnObject() throws Exception
    {
        assertThat(walk("{\"a\":{\"$date\":\"x\"}}")).isTrue();
        assertThat(visitor.visited).containsExactly("a", "a.$date");
    }

    @Test
    public void testValuesWithOnlyTheirExistence() throws Exception
    {
        assertThat(walk("{\"$vector\":[1],\"$vectorize\":\"x\",\"$lexical\":{\"y\":1},\"b\":{\"$binary\":\"\"}," +
                        "\"n\":[1e400,{\"$binary\":\"\"}],\"a\":{\"$vector\":[1]}}")).isTrue();
        assertThat(visitor.visited).containsExactly("$vector", "$vectorize", "$lexical", "b", "n", "n.0", "n.1", "a",
                                                    "a.$vector", "a.$vector.0");
        assertThat(visitor.existence).containsExactly("$vector", "$vectorize", "$lexical", "b", "n.0", "n.1");
        assertThat(visitor.arraysOfElements).containsExactly("a.$vector");
    }

    @Test
    public void testTopLevelIdIsSkipped() throws Exception
    {
        limits.maxPathLength(1);
        assertThat(walk("{\"_id\":{\"x\":1},\"a\":1}")).isTrue();
        assertThat(visitor.visited).containsExactly("a");
        limits.maxPathLength(5);
        assertThat(walk("{\"a\":{\"_id\":1},\"\":{\"_id\":1}}")).isTrue();
        assertThat(visitor.visited).containsExactly("a", "a._id", "._id");
    }

    @Test
    public void testRootMemberWithAnEmptyName() throws Exception
    {
        assertThat(walk("{\"\":[1,2]}")).isTrue();
        assertThat(visitor.visited).containsExactly(".0", ".1");
        assertThat(visitor.arraysOfElements).isEmpty();
        assertThat(visitor.existence).isEmpty();

        assertThat(walk("{\"\":1}")).isTrue();
        assertThat(visitor.visited).isEmpty();

        assertThat(walk("{\"\":{\"x\":1,\"y\":2}}")).isTrue();
        assertThat(visitor.visited).containsExactly(".x", ".y");
    }

    @Test
    public void testDepth() throws Exception
    {
        String text = "{\"a\":{\"b\":{\"c\":1}}}";
        limits.maxDepth(3);
        assertThat(walk(text)).isTrue();
        limits.maxDepth(2);
        assertThat(walk(text)).isFalse();
        assertThat(visitor.visited).containsExactly("a", "a.b");
        // nothing is lost in an empty container, or in a scalar
        assertThat(walk("{\"a\":{\"b\":{},\"c\":[],\"d\":{\"$date\":1}}}")).isTrue();
        assertThat(visitor.visited).containsExactly("a", "a.b", "a.c", "a.d");
        limits.maxDepth(1);
        assertThat(walk("{\"\":{\"a\":1}}")).isFalse();
        assertThat(visitor.visited).isEmpty();
    }

    @Test
    public void testDepthInsideArraysAndLaterSiblings() throws Exception
    {
        limits.maxDepth(2);
        assertThat(walk("{\"a\":[{\"b\":1},[2]],\"last\":1}")).isFalse();
        assertThat(visitor.visited).containsExactly("a", "a.0", "a.1", "last");
        assertThat(visitor.arraysOfElements).containsExactly("a", "a");
        limits.maxDepth(1);
        assertThat(walk("{\"a\":[1],\"b\":2}")).isFalse();
        assertThat(visitor.visited).containsExactly("a", "b");
    }

    @Test
    public void testPathLength() throws Exception
    {
        String text = "{\"a\":{\"bc\":{\"d\":1},\"e\":1},\"long\":1}";
        limits.maxPathLength(6);
        assertThat(walk(text)).isTrue();
        limits.maxPathLength(4);
        assertThat(walk(text)).isFalse();
        limits.maxPathLength(3);
        assertThat(walk(text)).isFalse();
        assertThat(visitor.visited).containsExactly("a", "a.e");
        // a position adds nothing
        assertThat(walk("{\"a\":[[{\"b\":1,\"cc\":1}]]}")).isFalse();
        assertThat(visitor.visited).containsExactly("a", "a.0", "a.0.0", "a.0.0.b");
    }

    @Test
    public void testPropertiesAndArrayLengthDoNotCut() throws Exception
    {
        limits.maxMembers(1).maxArrayElements(1);
        assertThat(walk("{\"a\":[1,2],\"b\":1}")).isTrue();
        assertThat(visitor.visited).hasSize(4);
    }

    @Test
    public void testTextOverTheLimitsIsNotParsed() throws Exception
    {
        String text = "{\"a\":[1,2]}";
        limits.maxDocumentBytes(11);
        assertThat(walk(text)).isTrue();
        assertThat(visitor.document).isNotNull();
        limits.maxDocumentBytes(10);
        for (String large : List.of(text, "not valid JSON"))
        {
            assertThat(walk(large)).isFalse();
            assertThat(visitor.document).isNull();
            assertThat(visitor.visited).isEmpty();
        }

        limits.maxDocumentBytes(100).maxParsedValues(3).maxIndexedValues(3).maxArrayElements(3);
        assertThat(walk(text)).isTrue();
        limits.maxParsedValues(2).maxIndexedValues(2).maxArrayElements(2);
        assertThat(walk(text)).isFalse();
        assertThat(visitor.document).isNull();
    }

    private boolean walk(String text) throws InvalidJsonException
    {
        visitor = new RecordingVisitor();
        return DocumentWalk.walk(ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8)), limits.build(), visitor);
    }
}
