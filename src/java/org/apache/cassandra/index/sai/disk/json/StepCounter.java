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

import org.apache.cassandra.index.json.text.SearchLimit;

/**
 * Collects small numbers of steps, as threads share the limit of a search.
 */
final class StepCounter
{
    private static final int MAX_STEPS = 1 << 14;

    private final SearchLimit limit;
    private long steps;
    private long total;

    StepCounter(SearchLimit limit)
    {
        this.limit = limit;
    }

    SearchLimit limit()
    {
        return limit;
    }

    void add(long more)
    {
        steps += more;
        total += more;
        if (steps >= MAX_STEPS)
            finish();
    }

    /**
     * @return the sum of all steps so far
     */
    long total()
    {
        return total;
    }

    /**
     * For steps that were counted before.
     */
    void addAgain(long more)
    {
        add(more);
        finish();
    }

    /**
     * To be called at the end. A few steps that are left out by one that isn't do no harm.
     */
    void finish()
    {
        long last = steps;
        steps = 0;
        for (; last > 0; last -= Integer.MAX_VALUE)
            limit.spend((int) Math.min(Integer.MAX_VALUE, last));
    }
}
