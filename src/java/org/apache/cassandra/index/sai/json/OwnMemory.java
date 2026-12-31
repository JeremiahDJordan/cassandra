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

package org.apache.cassandra.index.sai.json;

import java.util.IdentityHashMap;
import java.util.Map;

import org.apache.cassandra.index.json.text.SearchLimit;

/**
 * For a search within another one in the same segment, whose end mustn't release what the other one holds there.
 */
final class OwnMemory extends SearchLimit.Forwarding
{
    /** Stands for each segment. */
    private final Map<Object, Object> segments = new IdentityHashMap<>();

    OwnMemory(SearchLimit limit)
    {
        super(limit);
    }

    private Object own(Object segment)
    {
        return segments.computeIfAbsent(segment, key -> new Object());
    }

    @Override
    public void spend(int steps)
    {
        limit.spend(steps);
    }

    @Override
    public boolean spendOnWords(int steps, int matching)
    {
        return limit.spendOnWords(steps, matching);
    }

    @Override
    public boolean spendOnStartedWords(int steps, int matching)
    {
        return limit.spendOnStartedWords(steps, matching);
    }

    @Override
    public boolean spendOnCounts(int steps)
    {
        return limit.spendOnCounts(steps);
    }

    @Override
    public void hold(Object segment, Object part, long bytes)
    {
        limit.hold(own(segment), part, bytes);
    }

    @Override
    public boolean tryHold(Object segment, Object part, long bytes)
    {
        return limit.tryHold(own(segment), part, bytes);
    }

    @Override
    public void setClose(Object segment, Object part, Runnable close)
    {
        limit.setClose(own(segment), part, close);
    }

    @Override
    public void keep(Object segment, Object part)
    {
        limit.keep(own(segment), part);
    }

    @Override
    public void release(Object segment)
    {
        limit.release(own(segment));
    }

    @Override
    public void releaseTo(Object segment, Object part, long bytes)
    {
        limit.releaseTo(own(segment), part, bytes);
    }
}
