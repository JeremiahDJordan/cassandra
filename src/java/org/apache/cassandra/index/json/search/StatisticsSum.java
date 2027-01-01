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

package org.apache.cassandra.index.json.search;

import javax.annotation.Nullable;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.MessagingService;

/**
 * What the nodes have answered to one question, added up. Many nodes with other words each can have more than
 * a coordinator should keep for one query.
 */
final class StatisticsSum
{
    private static final long MAX_BYTES = 16 << 20;

    @Nullable
    private StatisticsAnswer sum;

    /**
     * @param answer that belongs to the sum then
     * @throws InvalidRequestException if the sum is too large
     */
    void add(StatisticsAnswer answer)
    {
        sum = sum == null ? answer : sum.plus(answer);
        checkSize();
    }

    /**
     * @param answer of a node whose rows count already, after those of the nodes whose rows count
     */
    void addUnknownWords(StatisticsAnswer answer)
    {
        sum = sum.plusUnknownWords(answer);
        checkSize();
    }

    private void checkSize()
    {
        if (isTooLarge() && sum.statistics != null)
            sum.statistics.leaveOutAllTerms();
        // the same words of several nodes are there once
        if (isTooLarge())
            throw new InvalidRequestException("Too many words of the index match the search. Use fewer words or paths, or a smaller maxExpansions");
    }

    private boolean isTooLarge()
    {
        return StatisticsAnswer.serializer.serializedSize(sum, MessagingService.current_version) > MAX_BYTES;
    }

    /**
     * @return {@code null} if no node has answered
     */
    @Nullable
    StatisticsAnswer get()
    {
        return sum;
    }
}
