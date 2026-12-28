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

package org.apache.cassandra.index.sai.disk;

import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;

/**
 * A segment of the index of an analyzed column that has what BM25 needs to score its rows.
 */
public interface Bm25Postings
{
    /**
     * Returns the postings of the given term with their frequencies, or {@code null} if the segment doesn't have it.
     */
    @Nullable
    PostingList bm25Postings(ByteBuffer term, QueryContext queryContext) throws IOException;

    /**
     * Opens a reader of the number of terms of each row, which the caller closes.
     */
    DocLengthsReader docLengths();
}
