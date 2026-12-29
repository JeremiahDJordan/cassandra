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

package org.apache.cassandra.index.sai.analyzer;

import java.util.List;

public final class PhraseModel
{
    private PhraseModel()
    {
    }

    /** A null in the phrase is a gap left by a stop word. */
    public static boolean contains(List<String> words, List<String> terms, int slop)
    {
        return contains(words, terms, slop, 0, new int[terms.size()]);
    }

    // Tries every choice of a separate word for each term, whose shifts from their places in the phrase have to be
    // within the slop of each other.
    private static boolean contains(List<String> words, List<String> terms, int slop, int term, int[] chosen)
    {
        if (term == terms.size())
            return true;
        if (terms.get(term) == null)
        {
            chosen[term] = -1;
            return contains(words, terms, slop, term + 1, chosen);
        }
        for (int i = 0; i < words.size(); i++)
        {
            boolean allowed = words.get(i).equals(terms.get(term));
            for (int j = 0; allowed && j < term; j++)
                if (chosen[j] >= 0)
                    allowed = chosen[j] != i && Math.abs((i - term) - (chosen[j] - j)) <= slop;
            chosen[term] = i;
            if (allowed && contains(words, terms, slop, term + 1, chosen))
                return true;
        }
        return false;
    }
}
