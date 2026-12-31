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

/**
 * The limits on one expression. A condition of a client can need several operators and groups in it.
 */
public final class FilterLimits
{
    /** Of the conditions as a client writes them. */
    public static final int MAX_CLAUSES = 64;
    public static final int MAX_DEPTH = 16;
    public static final FilterLimits DEFAULT = new FilterLimits(1_000, 256, 512, 40);

    public final int maxInValues;
    public final int maxProperties;
    public final int maxObjects;
    public final int maxDepth;

    FilterLimits(int maxInValues, int maxProperties, int maxObjects, int maxDepth)
    {
        this.maxInValues = maxInValues;
        this.maxProperties = maxProperties;
        this.maxObjects = maxObjects;
        this.maxDepth = maxDepth;
    }
}
