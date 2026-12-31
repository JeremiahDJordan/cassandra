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
 * The limit of a search with reads that can begin again, and then count once. For one thread.
 */
public final class RepeatableWork extends SearchLimit.Forwarding
{
    /** Since the start of the read. */
    private long steps;
    private long stepsOnWords;
    private long stepsOnCounts;
    private long matching;

    public RepeatableWork(SearchLimit limit)
    {
        super(limit);
    }

    void start()
    {
        steps = 0;
        stepsOnWords = 0;
        stepsOnCounts = 0;
        matching = 0;
    }

    /**
     * To be called when the read begins again.
     */
    void giveBack()
    {
        limit.giveBack(steps, stepsOnWords, stepsOnCounts, matching);
        start();
    }

    @Override
    public void spend(int steps)
    {
        limit.spend(steps);
        this.steps += steps;
    }

    @Override
    public boolean spendOnWords(int steps, int matching)
    {
        boolean isWithin = limit.spendOnWords(steps, matching);
        this.steps += steps;
        stepsOnWords += steps;
        this.matching += matching;
        return isWithin;
    }

    @Override
    public boolean spendOnStartedWords(int steps, int matching)
    {
        boolean isWithin = limit.spendOnStartedWords(steps, matching);
        this.steps += steps;
        stepsOnWords += steps;
        this.matching += matching;
        return isWithin;
    }

    @Override
    public boolean spendOnCounts(int steps)
    {
        boolean isWithin = limit.spendOnCounts(steps);
        this.steps += steps;
        stepsOnCounts += steps;
        return isWithin;
    }

    @Override
    public void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
    {
        limit.giveBack(steps, stepsOnWords, stepsOnCounts, matching);
        this.steps -= steps;
        this.stepsOnWords -= stepsOnWords;
        this.stepsOnCounts -= stepsOnCounts;
        this.matching -= matching;
    }
}
