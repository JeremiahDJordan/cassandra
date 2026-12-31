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
        if (!ranked.phrases.isEmpty())
        {
            float score = 0;
            for (int i = 0; i < ranked.phrases.size(); i++)
            {
                TextPhrase phrase = ranked.phrases.get(i);
                TextDocument.Text text = document.text(phrase.path());
                if (text != null)
                    score = Math.max(score, ranked.phraseScore(i, phrase.frequency(text), text.encodedLength()));
            }
            return score > 0 ? score : Float.NaN;
        }
        if (ranked.isOfOnePath())
            return scoreOfPaths(document);

        double sum = 0;
        int found = 0;
        for (int word = 0; word < ranked.wordCount(); )
        {
            double part = ranked.parts(word, document).sum();
            word = next(word);
            if (part > 0)
            {
                found++;
                sum += part;
            }
            else if (ranked.isAll())
            {
                return Float.NaN;
            }
        }
        return found > 0 && (ranked.isAll() || found >= ranked.minWords()) ? (float) sum : Float.NaN;
    }

    private float scoreOfPaths(TextDocument document)
    {
        double[] sums = new double[ranked.fieldCount()];
        int[] found = new int[sums.length];
        for (int word = 0; word < ranked.wordCount(); word = next(word))
        {
            RankedText.Parts parts = ranked.parts(word, document);
            for (int field = 0; field < sums.length; field++)
            {
                float part = parts.ofField(field);
                if (part > 0)
                {
                    sums[field] += part;
                    found[field]++;
                }
            }
        }
        double best = 0;
        double sum = 0;
        for (int field = 0; field < sums.length; field++)
        {
            int needed = ranked.minWords(field);
            if (needed > 0 && found[field] >= needed)
            {
                best = Math.max(best, sums[field]);
                sum += sums[field];
            }
        }
        return sum > 0 ? (float) ranked.scoreOfPaths(best, sum) : Float.NaN;
    }

    /**
     * @return the place of the next word, after the other forms of this one
     */
    private int next(int word)
    {
        do
            word++;
        while (word < ranked.wordCount() && ranked.isAlternative(word));
        return word;
    }
}
