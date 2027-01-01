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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;

/**
 * What a {@link DocumentSource} finds in a row. Valid as long as the row.
 */
public interface RowDocument
{
    /**
     * @return the write time, of a deletion as well
     */
    long timestamp();

    /**
     * @return the least write time of anything in it, a deletion included
     */
    default long oldestTimestamp()
    {
        return timestamp();
    }

    boolean isDeletion();

    /**
     * @return false for a deletion and after the document has expired
     */
    boolean isLive(long nowInSec);

    /**
     * Tells documents with the same key and write time apart.
     */
    long hash();

    /**
     * @return whether the other one was made from the same data in memory
     */
    boolean isSameAs(RowDocument other);

    /**
     * @return whether an index would have the same of both
     */
    boolean hasSameContent(RowDocument other);

    /**
     * @param patternPaths those that have the keys for patterns
     * @param textPaths the analyzed paths, or {@code null} if there are none
     * @return what an index has of the document
     */
    PreparedDocument prepare(Set<String> patternPaths, @Nullable TextPaths textPaths);

    /**
     * @param key the serialized partition key; its position is not changed
     * @param nowInSec the values that aren't live then don't count
     * @param onWords gets the number of words that the document was cut into, if there are any
     */
    boolean matches(JsonMatcher matcher, ByteBuffer key, long nowInSec, IntConsumer onWords);

    /**
     * @return whether {@link #hash} takes less time than {@link #matches}
     */
    boolean isFasterToCompare(JsonMatcher matcher);

    /**
     * @param nowInSec the values that aren't live then don't count
     * @return the values that the matcher needs, {@code null} if the document isn't valid
     */
    @Nullable
    MatchedDocument parse(JsonMatcher matcher, long nowInSec);
}
