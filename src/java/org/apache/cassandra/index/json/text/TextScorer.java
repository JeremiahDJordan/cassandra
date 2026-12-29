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

import javax.annotation.Nullable;

/**
 * Gives a document the score that a segment gives it. Safe to share between threads.
 */
public final class TextScorer
{
    private final RankedText ranked;
    /** Of the search whose documents are left out, or {@code null}. */
    @Nullable
    private final TextScorer best;

    public TextScorer(RankedText ranked)
    {
        this.ranked = ranked;
        this.best = ranked.best() == null ? null : new TextScorer(ranked.best());
    }

    /**
     * @return {@link Float#NaN} when the document is not in the answer
     */
    public float score(@Nullable TextDocument document)
    {
        if (document == null || best != null && !Float.isNaN(best.score(document)))
            return Float.NaN;

        double sum = 0;
        boolean isFound = false;
        for (int word = 0; word < ranked.wordCount(); )
        {
            float part = ranked.bestPart(word++, document);
            for (; word < ranked.wordCount() && ranked.isAlternative(word); word++)
            {
                float other = ranked.bestPart(word, document);
                part = part >= other || Float.isNaN(other) ? part : other;
            }
            if (!Float.isNaN(part))
            {
                isFound = true;
                sum += part;
            }
            else if (ranked.isAll())
            {
                return Float.NaN;
            }
        }
        return isFound ? (float) sum : Float.NaN;
    }
}
