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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;

/**
 * What the parts of rows in one or several other sources do to the values of a source. A row can be one or the other, or neither.
 */
interface RowChanges
{
    /**
     * @return whether the row has lost the value to a newer part
     */
    boolean isReplaced(int row) throws IOException;

    /**
     * @return whether the times of the parts don't decide, or only the parts together tell about the value
     */
    boolean isInDoubt(int row) throws IOException;
}
