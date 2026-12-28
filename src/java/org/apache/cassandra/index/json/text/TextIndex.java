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

import java.io.IOException;

import org.apache.cassandra.index.json.pattern.Words;

/**
 * The counts of one segment, on disk or in memory. Rows that were deleted or replaced are in them.
 */
public interface TextIndex
{
    /**
     * @param path its place in the {@link TextPaths}
     * @return the rows with a text at the path
     */
    long documents(int path) throws IOException;

    /**
     * @return the lengths of these texts together
     */
    long length(int path) throws IOException;

    /**
     * @return the rows that have the word at the path, or 0
     */
    long documents(int path, byte[] word) throws IOException;

    /**
     * @return the different words at the path
     */
    Words wordList(int path) throws IOException;

    /**
     * @return what one reader of the files holds of them at most, 0 if they are mapped or there are none
     */
    default int bytesOfReader()
    {
        return 0;
    }
}
