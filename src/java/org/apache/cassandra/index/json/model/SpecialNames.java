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

import java.util.Set;

/**
 * The member names that have a meaning of their own in a document.
 */
public final class SpecialNames
{
    /** At the top level: the partition key. */
    public static final String ID = "_id";

    static final String DATE = "$date";
    static final String UUID = "$uuid";
    static final String OBJECT_ID = "$objectId";
    static final String BINARY = "$binary";

    private static final Set<String> EXTENDED_VALUES = Set.of(DATE, UUID, OBJECT_ID, BINARY);
    private static final Set<String> RESERVED_FIELDS = Set.of("$vector", "$vectorize", "$lexical");

    private SpecialNames()
    {
    }

    /**
     * @return whether an object with only this member is written for an extended value, as {@code {"$date": 5}}
     */
    public static boolean isExtendedValue(String name)
    {
        return EXTENDED_VALUES.contains(name);
    }

    /**
     * @return whether the name is, at the top level, the one of a field of which only the existence is indexed
     */
    public static boolean isReservedField(String name)
    {
        return RESERVED_FIELDS.contains(name);
    }
}
