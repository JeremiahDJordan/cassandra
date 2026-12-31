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

package org.apache.cassandra.index.json.query;

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.Numbers;

/**
 * A partition key, or the bound of a range on it, as the value that has its order. It is a value as those of a
 * document, and is indexed and sorted as they are.
 */
public final class IdValue
{
    private final JsonValue.Kind kind;
    @Nullable
    private final Object value;

    IdValue(JsonValue.Kind kind, @Nullable Object value)
    {
        this.kind = kind;
        this.value = value;
    }

    /**
     * @return {@link JsonValue.Kind#STRING}, {@link JsonValue.Kind#NUMBER}, {@link JsonValue.Kind#BOOLEAN} or
     * {@link JsonValue.Kind#DATE}: always the same for one type of key
     */
    public JsonValue.Kind kind()
    {
        return kind;
    }

    /**
     * @return the bytes of a string, as they are in the key: they have its order, and may not be well-formed UTF-8. They
     * must not be modified
     */
    public byte[] utf8()
    {
        return (byte[]) value;
    }

    /**
     * @return a canonical value of {@link Numbers}, or {@code null} when the number is unrepresentable: outside every
     * range, and after all the others in the order. Never {@code null} for a bound
     */
    @Nullable
    public Number number()
    {
        return (Number) value;
    }

    public boolean bool()
    {
        return (Boolean) value;
    }

    /**
     * @return the milliseconds of a date
     */
    public long millis()
    {
        return (Long) value;
    }
}
