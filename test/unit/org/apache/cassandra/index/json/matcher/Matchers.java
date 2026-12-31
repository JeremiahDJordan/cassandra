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

package org.apache.cassandra.index.json.matcher;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.Texts;

/**
 * Helpers for building matchers of a filter written as JSON.
 */
final class Matchers
{
    static final int MAX_NUMBER_LENGTH = 100;

    private Matchers()
    {
    }

    /**
     * @param keyType {@code null} for a partition key of several columns
     */
    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType)
    throws InvalidExpressionException
    {
        return onCoordinator(filter, keyType, MAX_NUMBER_LENGTH);
    }

    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType, int maxNumberLength)
    throws InvalidExpressionException
    {
        return onCoordinator(filter, keyType, maxNumberLength, Texts.NO_PATHS);
    }

    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType, TextPaths textPaths)
    throws InvalidExpressionException
    {
        return onCoordinator(filter, keyType, MAX_NUMBER_LENGTH, textPaths);
    }

    static JsonMatcher onCoordinator(String filter, @Nullable AbstractType<?> keyType, int maxNumberLength, TextPaths textPaths)
    throws InvalidExpressionException
    {
        ByteBuffer text = expression(filter);
        QueryExpression parsed = QueryExpressionParser.parseStatement(text, maxNumberLength, textPaths);
        return matcher(parsed, keyType, textPaths.forQuery(parsed));
    }

    private static JsonMatcher matcher(QueryExpression expression, @Nullable AbstractType<?> keyType, TextPaths textPaths)
    throws InvalidExpressionException
    {
        IdType idType = keyType == null ? null : new IdType(keyType, expression.maxNumberLength());
        return new JsonMatcher(new IdConditions(expression, idType), textPaths);
    }

    private static ByteBuffer expression(String filter)
    {
        return utf8("{\"filter\":" + filter + '}');
    }

    static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * @return the bytes in a buffer of the kind given, with other bytes around them
     */
    static ByteBuffer buffer(byte[] bytes, int kind)
    {
        ByteBuffer buffer = kind % 2 == 0 ? ByteBuffer.allocate(bytes.length + 2)
                                          : ByteBuffer.allocateDirect(bytes.length + 2);
        buffer.put((byte) '}').put(bytes).put((byte) '{');
        buffer.position(1).limit(bytes.length + 1);
        return kind >= 2 ? buffer.slice().asReadOnlyBuffer() : buffer;
    }
}
