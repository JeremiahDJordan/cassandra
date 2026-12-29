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
package org.apache.cassandra.index.json.text;

/**
 * Where the rows of a source are in the segment that is written.
 */
public interface RowMap
{
    int DROPPED = -1;

    /**
     * @return the row of the output, or {@link #DROPPED}
     */
    int outputRow(int row);

    /**
     * @return whether the rows that are kept are in the same order in both
     */
    default boolean isAscending()
    {
        return true;
    }
}
