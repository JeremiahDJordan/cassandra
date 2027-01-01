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

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Runs the sorted reads of other coordinators as any other read, and stops those that a coordinator doesn't need any more.
 */
public final class SortedReadVerbHandler implements IVerbHandler<ReadCommand>
{
    public static final SortedReadVerbHandler instance = new SortedReadVerbHandler();

    private static final class Running
    {
        private final Pair<InetAddressAndPort, Long> page;
        private final SortedReadCommand command;
        private volatile Runnable endWait = () -> {};

        private Running(Pair<InetAddressAndPort, Long> page, SortedReadCommand command)
        {
            this.page = page;
            this.command = command;
        }
    }

    private final Set<Running> running = ConcurrentHashMap.newKeySet();
    /** A read can wait for a thread when the message that stops it comes. */
    private final Cache<Pair<InetAddressAndPort, Long>, Boolean> stopped = Caffeine.newBuilder()
                                                                                   .expireAfterWrite(10, SECONDS)
                                                                                   .maximumSize(10_000)
                                                                                   .executor(ImmediateExecutor.INSTANCE)
                                                                                   .build();

    private SortedReadVerbHandler()
    {
    }

    @Override
    public void doVerb(Message<ReadCommand> message) throws IOException
    {
        SortedReadCommand command = (SortedReadCommand) message.payload;
        Running read = new Running(Pair.create(message.from(), command.page()), command);
        running.add(read);
        // looked up after the read was added, so that no stop comes between
        if (stopped.getIfPresent(read.page) != null)
        {
            running.remove(read);
            return;
        }
        int slots = command.slots();
        if (slots == 0)
        {
            run(read, message);
            return;
        }

        Supplier<Void> search = () -> {
            run(read, message);
            return null;
        };
        RankedReads.instance.submit(new SearchOfCommand(command, message.expiresAtNanos()), slots, command.mayRefuse(), search, endWait -> read.endWait = endWait)
                            .addCallback(done -> {}, failure -> {
                                running.remove(read);
                                if (!command.isStopped())
                                    MessagingService.instance().inboundSink.fail(message.header, failure);
                            });
    }

    private void run(Running read, Message<ReadCommand> message)
    {
        SortedReadCommand command = read.command;
        try
        {
            ReadCommandVerbHandler.instance.doVerb(message);
        }
        catch (RuntimeException e)
        {
            // the coordinator that has stopped the read doesn't wait for an answer
            if (!command.isStopped() || !Throwables.isCausedBy(e, AbortedOperationException.class))
                throw e;
        }
        finally
        {
            running.remove(read);
        }
    }

    void stop(InetAddressAndPort coordinator, long page)
    {
        Pair<InetAddressAndPort, Long> ended = Pair.create(coordinator, page);
        stopped.put(ended, true);
        for (Running read : running)
        {
            if (read.page.equals(ended))
            {
                read.command.stop();
                read.endWait.run();
            }
        }
    }
}
