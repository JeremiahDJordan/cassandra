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
 * The lowest score that can still be in the answer of a search, shared by its segments, also when they are searched side
 * by side. A row with exactly this score still counts, as its key can come first.
 */
public final class WorstScore
{
    private volatile float score;

    public float get()
    {
        return score;
    }

    /**
     * To be called with the lowest score of as many rows as the answer has.
     */
    public synchronized void raise(float score)
    {
        if (score > this.score)
            this.score = score;
    }
}
