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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;

/**
 * Rows that are read from the files of a segment as a search goes through them.
 */
interface RowsOnDisk
{
    /**
     * Asks for what is read first, before the rows of several segments are read, without starting to load it.
     *
     * @param runs the rows that are wanted, for each run the first one and the one after the last
     * @param count how many a page may need
     */
    void askForRows(int[] runs, int count) throws IOException;
}
