/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.hints;

import java.nio.channels.ClosedByInterruptException;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

import com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.JMXEnabledThreadPoolExecutor;
import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_REWRITING_HINTS_ON_HOST_LEFT;

/**
 * A multi-threaded (by default) executor for dispatching hints.
 *
 * Most of dispatch is triggered by {@link HintsDispatchTrigger} running every ~10 seconds.
 */
final class HintsDispatchExecutor
{
    private static final Logger logger = LoggerFactory.getLogger(HintsDispatchExecutor.class);

    private final File hintsDirectory;
    private final JMXEnabledThreadPoolExecutor executor;
    private final AtomicBoolean isPaused;
    private final Predicate<UUID> isAlive;
    private final Map<UUID, Future> scheduledDispatches;
    private int dispatchedFiles; // files taken from their store whose dispatch isn't done, guarded by this

    HintsDispatchExecutor(File hintsDirectory, int maxThreads, AtomicBoolean isPaused, Predicate<UUID> isAlive)
    {
        this.hintsDirectory = hintsDirectory;
        this.isPaused = isPaused;
        this.isAlive = isAlive;

        scheduledDispatches = new ConcurrentHashMap<>();
        executor = new JMXEnabledThreadPoolExecutor(maxThreads, 1, TimeUnit.MINUTES,
                                                    new LinkedBlockingQueue<>(),
                                                    new NamedThreadFactory("HintsDispatcher", Thread.MIN_PRIORITY),
                                                    "internal");
    }

    /*
     * It's safe to terminate dispatch in process and to deschedule dispatch.
     */
    void shutdownBlocking()
    {
        scheduledDispatches.clear();
        executor.shutdownNow();
        try
        {
            executor.awaitTermination(1, TimeUnit.MINUTES);
        }
        catch (InterruptedException e)
        {
            throw new AssertionError(e);
        }
    }

    boolean isScheduled(HintsStore store)
    {
        return scheduledDispatches.containsKey(store.hostId);
    }

    Future dispatch(HintsStore store)
    {
        return dispatch(store, store.hostId);
    }

    Future dispatch(HintsStore store, UUID hostId)
    {
        /*
         * It is safe to perform dispatch for the same host id concurrently in two or more threads,
         * however there is nothing to win from it - so we don't.
         *
         * Additionally, having just one dispatch task per host id ensures that we'll never violate our per-destination
         * rate limit, without having to share a ratelimiter between threads.
         *
         * It also simplifies reasoning about dispatch sessions.
         */
        return scheduledDispatches.computeIfAbsent(hostId, uuid -> executor.submit(new DispatchHintsTask(store, hostId)));
    }

    Future transfer(HintsCatalog catalog, Supplier<UUID> hostIdSupplier)
    {
        return executor.submit(new TransferHintsTask(catalog, hostIdSupplier));
    }

    void completeDispatchBlockingly(HintsStore store)
    {
        Future future = scheduledDispatches.get(store.hostId);
        try
        {
            if (future != null)
                future.get();
        }
        catch (ExecutionException | InterruptedException e)
        {
            throw new RuntimeException(e);
        }
    }

    private synchronized HintsDescriptor pollFile(HintsStore store)
    {
        HintsDescriptor descriptor = store.poll();
        if (descriptor != null)
            dispatchedFiles++;
        return descriptor;
    }

    private synchronized void onFileDispatched()
    {
        dispatchedFiles--;
        notifyAll();
    }

    /*
     * Will return true once a store has files, false once none has and no file is being dispatched. After the deadline
     * it waits for one more dispatched file at most, and returns true if others are still being dispatched then.
     */
    private synchronized boolean awaitFiles(HintsCatalog catalog, long deadline)
    {
        try
        {
            while (!catalog.hasFiles())
            {
                if (dispatchedFiles == 0)
                    return false;
                wait();
                if (dispatchedFiles > 0 && System.nanoTime() - deadline > 0)
                    return true;
            }
            return true;
        }
        catch (InterruptedException e)
        {
            throw new RuntimeException(e);
        }
    }

    void interruptDispatch(UUID hostId)
    {
        Future future = scheduledDispatches.remove(hostId);

        if (null != future)
            future.cancel(true);
    }

    private final class TransferHintsTask implements Runnable
    {
        private final HintsCatalog catalog;

        /*
         * Supplies target hosts to stream to. Generally returns the one the DynamicSnitch thinks is closest.
         * We use a supplier here to be able to get a new host if the current one dies during streaming.
         */
        private final Supplier<UUID> hostIdSupplier;

        private TransferHintsTask(HintsCatalog catalog, Supplier<UUID> hostIdSupplier)
        {
            this.catalog = catalog;
            this.hostIdSupplier = hostIdSupplier;
        }

        @Override
        public void run()
        {
            UUID hostId = hostIdSupplier.get();
            InetAddressAndPort address = HintsEndpointProvider.instance.endpointForHost(hostId);
            logger.info("Transferring all hints to {}: {}", address, hostId);
            if (transfer(hostId))
                return;

            logger.warn("Failed to transfer all hints to {}: {}; will retry in {} seconds", address, hostId, 10);

            try
            {
                TimeUnit.SECONDS.sleep(10);
            }
            catch (InterruptedException e)
            {
                throw new RuntimeException(e);
            }

            hostId = hostIdSupplier.get();
            address = HintsEndpointProvider.instance.endpointForHost(hostId);
            logger.info("Transferring all hints to {}: {}", address, hostId);
            if (!transfer(hostId))
            {
                logger.error("Failed to transfer all hints to {}: {}", address, hostId);
                throw new RuntimeException("Failed to transfer all hints to " + address + ": " + hostId);
            }
        }

        private boolean transfer(UUID hostId)
        {
            // go on with the files that an ordinary dispatch puts back, but not without end: hints can keep arriving
            // for hosts that are up
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DatabaseDescriptor.getMaxHintWindow());
            boolean delivered;
            do
            {
                delivered = true;
                for (HintsStore store : (Iterable<HintsStore>) catalog.stores()::iterator)
                    delivered &= new DispatchHintsTask(store, hostId, true).dispatch();

                if (!awaitFiles(catalog, deadline))
                    return true;
            }
            while (delivered && System.nanoTime() - deadline < 0);

            return false;
        }
    }

    private final class DispatchHintsTask implements Runnable
    {
        private final HintsStore store;
        private final UUID hostId;
        private final RateLimiter rateLimiter;
        private final boolean isTransfer;

        DispatchHintsTask(HintsStore store, UUID hostId, boolean isTransfer)
        {
            this.store = store;
            this.hostId = hostId;
            this.rateLimiter = HintsRateLimiterFactory.instance.create(hostId, isTransfer);
            this.isTransfer = isTransfer;
        }

        DispatchHintsTask(HintsStore store, UUID hostId)
        {
            this(store, hostId, false);
        }

        public void run()
        {
            try
            {
                dispatch();
            }
            finally
            {
                scheduledDispatches.remove(hostId);
            }
        }

        /*
         * Will return true if all files were dispatched, false if dispatch is paused or we hit a failure.
         */
        private boolean dispatch()
        {
            while (true)
            {
                if (isPaused.get())
                    return false;

                HintsDescriptor descriptor = pollFile(store);
                if (descriptor == null)
                    return true;

                try
                {
                    if (!dispatch(descriptor))
                        return false;
                }
                catch (FSReadError e)
                {
                    // the read was interrupted, the file isn't corrupt
                    if (e.getCause() instanceof ClosedByInterruptException)
                    {
                        logger.info("Dispatch of hints file {} was interrupted", descriptor.fileName());
                        store.offerFirst(descriptor);
                        return false;
                    }

                    logger.error(String.format("Failed to dispatch hints file %s: file is corrupted", descriptor.fileName()), e);
                    store.cleanUp(descriptor);
                    store.markCorrupted(descriptor);
                    throw e;
                }
                finally
                {
                    onFileDispatched();
                }
            }
        }

        /*
         * Will return true if dispatch was successful, false if we hit a failure (destination node went down, for example).
         */
        private boolean dispatch(HintsDescriptor descriptor)
        {
            logger.debug("Dispatching hints file {}", descriptor.fileName());

            InetAddressAndPort address = HintsEndpointProvider.instance.endpointForHost(hostId);
            if (address != null)
                return deliver(descriptor, address);

            // address == null means the target no longer exist; find new home for each hint entry.
            if (SKIP_REWRITING_HINTS_ON_HOST_LEFT.getBoolean())
            {
                logger.debug("Host {} is no longer a member of cluster, dropping hints", hostId);
                store.cleanUp(descriptor);
                store.delete(descriptor);
            }
            else
                convert(descriptor);
            return true;
        }

        private boolean deliver(HintsDescriptor descriptor, InetAddressAndPort address)
        {
            File file = new File(hintsDirectory, descriptor.fileName());
            InputPosition offset = store.getDispatchOffset(descriptor);

            // Abort when the node we deliver to goes down. On a transfer (decommission) that is the transfer
            // target, not descriptor.hostId: the node the hints were written for is typically down, which is
            // why the hints exist, and testing it would abort every transfer of such hints.
            BooleanSupplier shouldAbort = () -> !isAlive.test(hostId) || isPaused.get();

            Optional<Integer> optVersion = HintsEndpointProvider.instance.versionForEndpoint(address);
            if (optVersion.isEmpty())
            {
                logger.debug("Cannot deliver handoff to endpoint {}: its version is unknown. This should be temporary.", address);
                store.offerFirst(descriptor);
                return false;
            }

            // A node may acknowledge a hint whose table it doesn't know as one for a dropped table while it is only
            // behind on the table's creation, as Apache nodes and DataStax nodes without the schema check of
            // HintVerbHandler do, so hints wait until the node has the schema of this node.
            if (!isTransfer && !HintsEndpointProvider.instance.isSameSchemaVersion(hostId))
            {
                store.offerFirst(descriptor);
                logger.debug("Not delivering hints to endpoint {} until it has the schema version of this node", address);
                return false;
            }

            try (HintsDispatcher dispatcher = HintsDispatcher.create(file, rateLimiter, address, descriptor.hostId, optVersion.get(), shouldAbort))
            {
                if (offset != null)
                    dispatcher.seek(offset);

                if (dispatcher.dispatch())
                {
                    store.delete(descriptor);
                    store.cleanUp(descriptor);
                    logger.info("Finished hinted handoff of file {} to endpoint {}: {}", descriptor.fileName(), address, hostId);
                    return true;
                }
                else
                {
                    store.markDispatchOffset(descriptor, dispatcher.dispatchPosition());
                    store.offerFirst(descriptor);
                    logger.info("Finished hinted handoff of file {} to endpoint {}: {}, partially", descriptor.fileName(), address, hostId);
                    return false;
                }
            }
        }

        // for each hint in the hints file for a node that isn't part of the ring anymore, write RF hints for each replica
        private void convert(HintsDescriptor descriptor)
        {
            File file = new File(hintsDirectory, descriptor.fileName());

            try (HintsReader reader = HintsReader.open(file, rateLimiter))
            {
                reader.forEach(page -> page.hintsIterator().forEachRemaining(HintsService.instance::writeForAllReplicas));
                store.delete(descriptor);
                store.cleanUp(descriptor);
                logger.info("Finished converting hints file {}", descriptor.fileName());
            }
        }
    }

    public boolean isPaused()
    {
        return isPaused.get();
    }

    public boolean hasScheduledDispatches()
    {
        return !scheduledDispatches.isEmpty();
    }

    public void updateDispatcherConcurrency(int concurrency)
    {
        logger.info("updating HintsDispatchExecutor with new concurrency = {} (current value = {})", concurrency, executor.getCorePoolSize());
        if (concurrency > executor.getCorePoolSize())
        {
            // we are increasing the value
            executor.setMaximumPoolSize(concurrency);
            executor.setCorePoolSize(concurrency);
        }
        else if (concurrency < executor.getCorePoolSize())
        {
            // we are reducing the value
            executor.setCorePoolSize(concurrency);
            executor.setMaximumPoolSize(concurrency);
        }
    }

    public int getDispatcherCorePoolSize()
    {
        return executor.getCorePoolSize();
    }

    public int getDispatcherMaxPoolSize()
    {
        return executor.getMaximumPoolSize();
    }
}
