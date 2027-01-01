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
package org.apache.cassandra.service.reads.sorted;

import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;

final class SearchOfCommand implements RankedReads.Work
{
    private final SortedReadCommand command;
    private final long expiresAtNanos;

    SearchOfCommand(SortedReadCommand command, long expiresAtNanos)
    {
        this.command = command;
        this.expiresAtNanos = expiresAtNanos;
    }

    @Override
    public long expiresAtNanos()
    {
        return expiresAtNanos;
    }

    @Override
    public boolean isOver()
    {
        return command.isStopped() || remainingNanos() <= 0;
    }

    @Override
    public void start()
    {
        if (isOver())
            throw new AbortedOperationException();
    }
}
