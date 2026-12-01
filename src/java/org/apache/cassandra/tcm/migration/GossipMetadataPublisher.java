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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutionFailure;
import org.apache.cassandra.concurrent.SequentialExecutorPlus;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.TokenMap;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * Publishes the cluster metadata of a node in gossip mode, before its first epoch. The metadata is derived from a schema
 * and the gossip endpoint states by {@link GossipHelper#fromEndpointStates}, the only derivation of it: writers supply
 * a schema or a change of the endpoint states, never placements, and every publication derives the placements again.
 * <p>
 * Every change runs as a task on one thread, so the queue alone orders them, and publishes through
 * {@link LocalLog#publishFromGossip}, so a publication never overlaps the enactment of a log entry, and nothing is
 * published once the log has enacted one. Gossip callbacks only queue a derivation ({@link #gossipChanged}); other
 * callers may wait for their task outside the gossip stage. A task never waits inside the publisher: one that can't
 * proceed fails with a {@link FencedException}, and its caller waits on its own thread and submits it again.
 * <p>
 * A task can freeze the publisher: then it publishes nothing, gossip changes are only recorded, and the first
 * derivation after the publisher is unfrozen uses the endpoint states current then.
 */
public class GossipMetadataPublisher
{
    private static final Logger logger = LoggerFactory.getLogger(GossipMetadataPublisher.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    public static final GossipMetadataPublisher instance = new GossipMetadataPublisher(() -> ClusterMetadataService.instance().log(),
                                                                                       () -> Gossiper.instance.getEndpointStates(),
                                                                                       endpoint -> Gossiper.instance.isQuarantined(endpoint),
                                                                                       () -> Election.instance.isMigrating());

    private final Supplier<LocalLog> log;
    private final Supplier<Map<InetAddressAndPort, EndpointState>> endpointStates;
    private final Predicate<InetAddressAndPort> removed;
    private final BooleanSupplier fenced;
    private final SequentialExecutorPlus executor = executorFactory().sequential("GossipMetadataPublisher");
    private final AtomicBoolean derivationQueued = new AtomicBoolean();
    // set from before a derivation reads the endpoint states until its metadata is published
    private volatile boolean deriving;

    // only accessed by tasks
    private boolean frozen;
    private boolean changedWhileFrozen;
    private final List<Task<?>> afterUnfreeze = new ArrayList<>();

    /**
     * A change of the gossip-mode cluster metadata, run on the publisher's thread.
     */
    public interface Task<T>
    {
        T run(GossipMetadataPublisher publisher);
    }

    /**
     * Thrown by a task that can't proceed while the metadata service is being initialized.
     */
    public static class FencedException extends RuntimeException
    {
        public FencedException(String message)
        {
            super(message);
        }
    }

    @VisibleForTesting
    public GossipMetadataPublisher(Supplier<LocalLog> log,
                                   Supplier<Map<InetAddressAndPort, EndpointState>> endpointStates,
                                   Predicate<InetAddressAndPort> removed,
                                   BooleanSupplier fenced)
    {
        this.log = log;
        this.endpointStates = endpointStates;
        this.removed = removed;
        this.fenced = fenced;
    }

    /**
     * Queues a derivation from the endpoint states, unless one is queued already; it doesn't wait for it.
     */
    public void gossipChanged()
    {
        if (derivationQueued.compareAndSet(false, true))
            executor.execute(this::deriveFromGossip);
    }

    /**
     * Queues the task. A task that fails because it is fenced isn't reported as an execution failure: its caller
     * waits and submits it again.
     */
    public <T> Future<T> submit(Task<T> task)
    {
        return submit(task, true);
    }

    private <T> Future<T> submit(Task<T> task, boolean reportFailure)
    {
        AsyncPromise<T> result = new AsyncPromise<>();
        executor.execute(() -> {
            try
            {
                result.trySuccess(task.run(this));
            }
            catch (Throwable t)
            {
                if (reportFailure && !(t instanceof FencedException))
                    ExecutionFailure.handle(t);
                result.tryFailure(t);
            }
        });
        return result;
    }

    /**
     * Runs the task and waits for it, rethrowing its failure; not from the gossip stage, whose callbacks only queue, nor
     * from a task, nor while holding a lock a publication takes.
     */
    public <T> T runBlocking(Task<T> task)
    {
        if (Stage.GOSSIP.executor().inExecutor() || executor.inExecutor()
            || Gossiper.isTaskLockHeldByCurrentThread() || (log.get() != null && log.get().isProcessingByCurrentThread()))
            throw new IllegalStateException("Can't wait for a gossip-mode metadata publication on this thread");
        try
        {
            // the caller gets the failure
            return submit(task, false).get();
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        catch (ExecutionException e)
        {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new RuntimeException(e.getCause());
        }
    }

    /**
     * Derives the cluster metadata from the given schema, or the current one if null, and the endpoint states current
     * now, and publishes it unless it equals the current metadata. {@code beforePublish} runs under the log's lock
     * right before the metadata is published.
     *
     * @return the published metadata; the current metadata if the derivation gave the same; null if the log has
     * enacted an epoch
     * @throws FencedException if the publisher is frozen
     */
    public ClusterMetadata publish(@Nullable DistributedSchema schema, Runnable beforePublish)
    {
        checkOnPublisherThread();
        if (frozen)
            throw new FencedException("Cluster metadata changes wait while the metadata service is being initialized");

        deriving = true;
        try
        {
            Map<InetAddressAndPort, EndpointState> states = withoutRemovedDuplicates(endpointStates.get(), removed);
            return log.get().publishFromGossip(current -> derive(current, schema == null ? current.schema : schema, states),
                                               beforePublish);
        }
        finally
        {
            deriving = false;
        }
    }

    /**
     * Runs {@code write} under the log's lock, as a publication runs its {@code beforePublish}, without publishing
     * anything: for a change of what the metadata is derived from that doesn't change the metadata.
     *
     * @return false, without running it, if the log has enacted an epoch
     * @throws FencedException if the publisher is frozen
     */
    public boolean writeWithoutPublishing(Runnable write)
    {
        checkOnPublisherThread();
        if (frozen)
            throw new FencedException("Cluster metadata changes wait while the metadata service is being initialized");

        return log.get().publishFromGossip(current -> {
            write.run();
            return current;
        }, () -> {}) != null;
    }

    /**
     * Whether a derivation may be about to publish endpoint states older than the current ones: a gossip change that
     * matches the committed metadata still needs a derivation then.
     */
    public boolean isDeriving()
    {
        return deriving;
    }

    /**
     * Fails a task that writes schema or admits a ring change while the metadata service is being initialized.
     */
    public void checkFence()
    {
        checkOnPublisherThread();
        if (fenced.getAsBoolean())
            throw new FencedException("The metadata service is being initialized");
    }

    public void freeze()
    {
        checkOnPublisherThread();
        frozen = true;
    }

    public void unfreeze()
    {
        checkOnPublisherThread();
        frozen = false;
        if (changedWhileFrozen)
        {
            changedWhileFrozen = false;
            gossipChanged();
        }
        afterUnfreeze.forEach(this::submit);
        afterUnfreeze.clear();
    }

    /**
     * Runs the task once the publisher is unfrozen, after the derivation the changes recorded while it was frozen queue.
     */
    public void afterUnfreeze(Task<?> task)
    {
        checkOnPublisherThread();
        afterUnfreeze.add(task);
    }

    public boolean isFrozen()
    {
        checkOnPublisherThread();
        return frozen;
    }

    private void deriveFromGossip()
    {
        derivationQueued.set(false);
        if (frozen)
        {
            changedWhileFrozen = true;
            return;
        }

        try
        {
            publish(null, () -> {});
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            noSpamLogger.warn("Could not derive the cluster metadata from gossip; keeping the current metadata until gossip changes again", t);
        }
    }

    /**
     * A copy of the endpoint states without those of endpoints gossip removed while another endpoint has their host id:
     * the address a node moved from, or the one {@link GossipCMSListener} refused for a host id collision. Gossip keeps
     * their states, and with equal generations the derivation couldn't tell which address the node has.
     */
    static Map<InetAddressAndPort, EndpointState> withoutRemovedDuplicates(Map<InetAddressAndPort, EndpointState> current, Predicate<InetAddressAndPort> removed)
    {
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : current.entrySet())
            states.put(entry.getKey(), new EndpointState(entry.getValue()));

        Map<String, InetAddressAndPort> kept = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
        {
            if (GossipHelper.hasNodeStates(entry.getValue()) && !removed.test(entry.getKey()))
                kept.put(entry.getValue().getApplicationState(ApplicationState.HOST_ID).value, entry.getKey());
        }
        states.entrySet().removeIf(entry -> {
            VersionedValue hostId = entry.getValue().getApplicationState(ApplicationState.HOST_ID);
            return hostId != null && removed.test(entry.getKey()) && kept.containsKey(hostId.value);
        });
        return states;
    }

    /**
     * The metadata derived from the schema and endpoint states, with the parts of the current metadata that are the
     * same, or the current metadata if all are.
     */
    @VisibleForTesting
    static ClusterMetadata derive(ClusterMetadata current, DistributedSchema schema, Map<InetAddressAndPort, EndpointState> states)
    {
        ClusterMetadata derived = GossipHelper.fromEndpointStates(states, current.partitioner, schema, current);
        Directory directory = derived.directory.equals(current.directory) && sameHostIds(derived.directory, current.directory)
                              ? current.directory : derived.directory;
        TokenMap tokenMap = derived.tokenMap.equals(current.tokenMap) ? current.tokenMap : derived.tokenMap;
        DataPlacements placements = derived.placements().equivalentTo(current.placements()) ? current.placements() : derived.placements();
        // the settled placements follow from the ring and the ring changes in flight, whose targets the directory and
        // the write placements don't all show
        if (schema == current.schema && directory == current.directory && tokenMap == current.tokenMap && placements == current.placements()
            && current.gossipModeRing() != null && derived.gossipModeRing().changes.equals(current.gossipModeRing().changes))
            return current;

        return new ClusterMetadata(Epoch.UPGRADE_GOSSIP,
                                   derived.partitioner,
                                   schema,
                                   directory,
                                   tokenMap,
                                   placements,
                                   derived.accordNodeInfos,
                                   derived.lockedRanges,
                                   derived.inProgressSequences,
                                   derived.consensusMigrationState,
                                   derived.extensions,
                                   derived.cmsMembership).setGossipModeRing(derived.gossipModeRing());
    }

    // the directory's equality leaves out the host ids of a node in gossip mode
    private static boolean sameHostIds(Directory derived, Directory current)
    {
        for (NodeId id : derived.peerIds())
        {
            if (!derived.hostId(id).equals(current.hostId(id)))
                return false;
        }
        return true;
    }

    private void checkOnPublisherThread()
    {
        if (!executor.inExecutor())
            throw new IllegalStateException("Gossip-mode cluster metadata changes run on the publisher's thread");
    }

    public void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        ExecutorUtils.shutdownAndWait(timeout, unit, executor);
    }
}
