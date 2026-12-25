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

package org.apache.cassandra.tcm.migration;

import java.lang.management.ManagementFactory;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.FutureTask;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.SchemaTransformations;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.schema.Views;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_ENDPOINTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_VERSIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Makes and exchanges the schema changes of a node before its first metadata epoch as DataStax 5.0 nodes do: a local
 * change is written to the schema tables and pushed to the live peers, and the node pulls the schema of a peer that
 * gossips another schema version than this node's, also when a peer of an earlier release comes back alive or restarts.
 * Nodes of an earlier release may not pull from or push to this release's nodes, so such a peer whose schema version
 * still differs once this node pulled from it gets the whole schema pushed, with the timestamps of its rows.
 * <p>
 * The schema version is the digest of the schema tables ({@link SchemaKeyspace#calculateSchemaDigest}), whose layout
 * is the one of the release the node upgrades from. A change of the schema tables is one task of the
 * {@link GossipMetadataPublisher}: on the schema current when it runs, the change is merged in memory with the rows of
 * the schema tables and its keyspaces are loaded from the result; only if that succeeds for all of them are the rows
 * written and the schema published, under the log's lock and after checking that the log has no epoch and the metadata
 * service isn't being initialized. A change that fails leaves the rows, the schema version and the schema unchanged; a
 * change from a peer that fails isn't pulled again from that peer until its schema version changes.
 * <p>
 * Adapted from DataStax 5.0's {@code MigrationCoordinator} and {@code DefaultSchemaUpdateHandler}.
 */
public class GossipSchemaCoordinator implements IEndpointStateChangeSubscriber
{
    private static final Logger logger = LoggerFactory.getLogger(GossipSchemaCoordinator.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);
    private static final Future<Void> FINISHED_FUTURE = ImmediateFuture.success(null);
    private static final long PULL_BACKOFF_INTERVAL_MS = 1000; // do not pull immediately if the previous pull failed
    private static final long FENCED_RETRY_INTERVAL_MS = 100;
    public static final int MAX_OUTSTANDING_VERSION_REQUESTS = 3;

    /** The key under which the DSE modes count the ignored schema pushes. */
    public static final String SCHEMA_PUSH_IGNORED = "schema push (ignored)";

    private static final String STILL_APPLYING = "the schema received from other nodes is still being applied and may replace the local schema";

    private static final class Holder
    {
        private static final GossipSchemaCoordinator instance = new GossipSchemaCoordinator(MessagingService.instance(),
                                                                                             () -> GossipMetadataPublisher.instance,
                                                                                             MAX_OUTSTANDING_VERSION_REQUESTS);
    }

    public static GossipSchemaCoordinator instance()
    {
        return Holder.instance;
    }

    private static ImmutableSet<UUID> getIgnoredVersions()
    {
        String s = IGNORED_SCHEMA_CHECK_VERSIONS.getString();
        if (s == null || s.isEmpty())
            return ImmutableSet.of();

        ImmutableSet.Builder<UUID> versions = ImmutableSet.builder();
        for (String version : s.split(","))
            versions.add(UUID.fromString(version));
        return versions.build();
    }

    private static Set<InetAddressAndPort> getIgnoredEndpoints()
    {
        Set<InetAddressAndPort> endpoints = new HashSet<>();

        String s = IGNORED_SCHEMA_CHECK_ENDPOINTS.getString();
        if (s == null || s.isEmpty())
            return endpoints;

        for (String endpoint : s.split(","))
        {
            try
            {
                endpoints.add(InetAddressAndPort.getByName(endpoint));
            }
            catch (UnknownHostException e)
            {
                throw new RuntimeException(e);
            }
        }
        return endpoints;
    }

    static class VersionInfo
    {
        final UUID version;

        /**
         * The set of endpoints containing this schema version
         */
        final Set<InetAddressAndPort> endpoints           = Sets.newConcurrentHashSet();
        /**
         * The set of endpoints from which we are already fetching the schema
         */
        final Set<InetAddressAndPort> outstandingRequests = Sets.newConcurrentHashSet();
        /**
         * The queue of endpoints from which we are going to fetch the schema
         */
        final Deque<InetAddressAndPort> requestQueue      = new ArrayDeque<>();

        /**
         * Whether this schema version have been received
         */
        volatile boolean receivedSchema;

        VersionInfo(UUID version)
        {
            this.version = version;
        }

        void markReceived()
        {
            if (receivedSchema)
                return;

            receivedSchema = true;
        }

        boolean wasReceived()
        {
            return receivedSchema;
        }

        @Override
        public String toString()
        {
            return "VersionInfo{" +
                   "version=" + version +
                   ", outstandingRequests=" + outstandingRequests +
                   ", requestQueue=" + requestQueue +
                   ", receivedSchema=" + receivedSchema +
                   '}';
        }
    }

    private final Map<UUID, VersionInfo> versionInfo = new HashMap<>();
    private final Map<InetAddressAndPort, UUID> endpointVersions = new HashMap<>();
    // the version of an endpoint whose schema failed to apply, which isn't pulled from it again
    private final Map<InetAddressAndPort, UUID> rejectedVersions = new HashMap<>();
    // the versions of an endpoint and of this node when its whole schema was last pushed to it
    private final Map<InetAddressAndPort, Pair<UUID, UUID>> fullPushes = new HashMap<>();
    private final Set<UUID> ignoredVersions = getIgnoredVersions();
    private final Set<InetAddressAndPort> ignoredEndpoints = getIgnoredEndpoints();
    private final Set<InetAddressAndPort> removedEndpoints = new HashSet<>();
    private final Set<InetAddressAndPort> lastPullFailures = new HashSet<>();
    private final AtomicReference<ScheduledFuture<?>> periodicPullTask = new AtomicReference<>();
    private final MessageDelivery messaging;
    private final Supplier<GossipMetadataPublisher> publisher;
    private final int maxOutstandingVersionRequests;

    private volatile AsyncPromise<Void> requestedReset;
    private volatile List<Mutation> unpushedSystemKeyspaceRows = Collections.emptyList();

    private static volatile GossipSchemaCoordinator started;

    @VisibleForTesting
    public GossipSchemaCoordinator(MessageDelivery messaging, Supplier<GossipMetadataPublisher> publisher, int maxOutstandingVersionRequests)
    {
        this.messaging = messaging;
        this.publisher = publisher;
        this.maxOutstandingVersionRequests = maxOutstandingVersionRequests;
    }

    /**
     * Whether the given metadata is of a node before its first epoch.
     */
    public static boolean isGossipMode(ClusterMetadata metadata)
    {
        return metadata.epoch.isBefore(Epoch.EMPTY);
    }

    /**
     * Whether a schema change on a node with the given metadata goes through this coordinator: before the first epoch,
     * and at the first epoch while this node migrates from gossip, between the two entries of the metadata service's
     * initialization. Clients and tools never migrate.
     */
    public static boolean routes(ClusterMetadata metadata)
    {
        return isGossipMode(metadata)
               || (metadata.epoch.is(Epoch.FIRST) && !DatabaseDescriptor.isClientOrToolInitialized() && Election.instance.isMigrating());
    }

    /**
     * Starts following the schema versions the peers gossip, and pulling the versions not received yet periodically.
     */
    public void start()
    {
        long interval = SCHEMA_PULL_INTERVAL_MS.getLong();
        logger.info("Starting the gossip-mode schema coordinator and scheduling pulling schema versions every {}", Duration.ofMillis(interval));
        Gossiper.instance.register(this);
        periodicPullTask.updateAndGet(task -> task == null
                                              ? ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(this::checkPeers, interval, interval, TimeUnit.MILLISECONDS)
                                              : task);
        started = this;
        reset();
    }

    /**
     * Stops the coordinator that was started, once this node has enacted the initialization of the metadata service.
     */
    public static void stopStarted()
    {
        GossipSchemaCoordinator coordinator = started;
        if (coordinator != null)
        {
            started = null;
            coordinator.stop();
        }
    }

    private synchronized void stop()
    {
        logger.info("Stopping the gossip-mode schema coordinator, as the metadata service is initialized");
        Gossiper.instance.unregister(this);
        ScheduledFuture<?> task = periodicPullTask.getAndSet(null);
        if (task != null)
            task.cancel(false);
        versionInfo.clear();
        endpointVersions.clear();
        rejectedVersions.clear();
        fullPushes.clear();
        lastPullFailures.clear();
    }

    @VisibleForTesting
    boolean isFollowing()
    {
        return periodicPullTask.get() != null;
    }

    /*
     * Local schema changes
     */

    /**
     * Applies a schema change made on this node before its first epoch and pushes it to the live peers. While the
     * metadata service is being initialized, the change waits, up to the request timeout: if the attempt is aborted, it
     * is applied through gossip; if the metadata service is initialized, it is committed by {@code commit}, as it is if
     * the log enacts an epoch before the change is written, or if the node has no gossip-mode metadata.
     */
    public ClusterMetadata submit(SchemaTransformation transformation, Function<SchemaTransformation, ClusterMetadata> commit)
    {
        long deadline = nanoTime() + DatabaseDescriptor.getRpcTimeout(TimeUnit.NANOSECONDS);
        while (true)
        {
            ClusterMetadata metadata = ClusterMetadata.current();
            if (!routes(metadata))
                return commit.apply(transformation);

            if (isGossipMode(metadata))
            {
                try
                {
                    LocalChange change = publisher.get().runBlocking(p -> applyLocal(p, transformation));
                    if (change != null)
                    {
                        markLocalVersionReceived(change.metadata.schema.getVersion());
                        if (!change.mutations.isEmpty())
                            Stage.MIGRATION.submit(() -> pushSchemaMutations(change.mutations));
                        return change.metadata;
                    }
                }
                catch (GossipMetadataPublisher.FencedException e)
                {
                    logger.debug("Schema change waits: {}", e.getMessage());
                }
            }

            if (nanoTime() > deadline)
                throw new OverloadedException("Schema changes wait while the metadata service is being initialized; retry the change");
            FBUtilities.sleepQuietly(FENCED_RETRY_INTERVAL_MS);
        }
    }

    private static class LocalChange
    {
        final ClusterMetadata metadata;
        final Collection<Mutation> mutations;

        LocalChange(ClusterMetadata metadata, Collection<Mutation> mutations)
        {
            this.metadata = metadata;
            this.mutations = mutations;
        }
    }

    /**
     * The local change as a task of the publisher, or null if the log has enacted an epoch.
     */
    private static LocalChange applyLocal(GossipMetadataPublisher publisher, SchemaTransformation transformation)
    {
        publisher.checkFence();
        ClusterMetadata current = ClusterMetadata.current();
        if (!isGossipMode(current))
            return null;

        Keyspaces before = current.schema.getKeyspaces();
        Keyspaces after;
        transformation.enterExecution();
        try
        {
            // the version a peer or a restart gives the tables it loads from the schema tables
            after = withEpoch(before, transformation.apply(current), Epoch.EMPTY);
        }
        finally
        {
            transformation.exitExecution();
        }

        Keyspaces.KeyspacesDiff diff = Keyspaces.diff(before, after);
        if (diff.isEmpty())
            return new LocalChange(current, Collections.emptyList());

        GossipSchemaGate.checkValues(SchemaKeyspace.layoutMode(), diff);
        Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(diff, transformation.fixedTimestampMicros().orElse(FBUtilities.timestampMicros()));
        Set<String> affected = SchemaKeyspace.affectedKeyspaces(mutations);
        Keyspaces written = SchemaKeyspace.fetchKeyspaces(affected, mutations, false);
        UUID digest = SchemaKeyspace.calculateSchemaDigest(mutations, false);
        Keyspaces readBack = DistributedSchema.fromSystemTables(before.without(affected).withAddedOrReplaced(written), digest).getKeyspaces();
        GossipSchemaGate.checkRoundTrip(after, readBack, affected);
        DistributedSchema schema = DistributedSchema.fromSystemTables(after, digest);
        ClusterMetadata published = publisher.publish(schema, () -> write(publisher, mutations, false));
        return published == null ? null : new LocalChange(published, mutations);
    }

    /**
     * The keyspaces a transformation gives, with the tables and views it creates or alters at the given epoch, as
     * {@link org.apache.cassandra.tcm.transformations.AlterSchema} gives them.
     */
    private static Keyspaces withEpoch(Keyspaces before, Keyspaces after, Epoch epoch)
    {
        Keyspaces.KeyspacesDiff diff = Keyspaces.diff(before, after);
        for (KeyspaceMetadata created : diff.created)
            after = after.withAddedOrUpdated(created.withSwapped(Tables.of(withEpoch(created.tables, epoch)))
                                                    .withSwapped(Views.of(withViewEpoch(created.views, epoch))));
        for (KeyspaceMetadata.KeyspaceDiff altered : diff.altered)
        {
            Tables tables = altered.after.tables;
            for (TableMetadata table : withEpoch(Iterables.concat(altered.tables.created, Iterables.transform(altered.tables.altered, d -> d.after)), epoch))
                tables = tables.withSwapped(table);
            Views views = altered.after.views;
            for (ViewMetadata view : withViewEpoch(Iterables.concat(altered.views.created, Iterables.transform(altered.views.altered, d -> d.after)), epoch))
                views = views.withSwapped(view);
            after = after.withAddedOrUpdated(altered.after.withSwapped(tables).withSwapped(views));
        }
        return after;
    }

    private static List<TableMetadata> withEpoch(Iterable<TableMetadata> tables, Epoch epoch)
    {
        List<TableMetadata> result = new ArrayList<>();
        for (TableMetadata table : tables)
            result.add(table.epoch.is(epoch) ? table : table.unbuild().epoch(epoch).build());
        return result;
    }

    private static List<ViewMetadata> withViewEpoch(Iterable<ViewMetadata> views, Epoch epoch)
    {
        List<ViewMetadata> result = new ArrayList<>();
        for (ViewMetadata view : views)
            result.add(view.metadata.epoch.is(epoch) ? view : view.copy(view.metadata.unbuild().epoch(epoch).build()));
        return result;
    }

    /**
     * Writes schema mutations under the log's lock, unless the metadata service is being initialized.
     */
    private static void write(GossipMetadataPublisher publisher, Collection<Mutation> mutations, boolean replace)
    {
        publisher.checkFence();
        if (replace)
            SchemaKeyspace.truncate();
        SchemaKeyspace.applyChanges(mutations);
    }

    /*
     * Schema changes from peers
     */

    /**
     * Applies schema mutations a peer pushed.
     */
    public void applyPushed(InetAddressAndPort from, Collection<Mutation> mutations)
    {
        if (!exchangesSchemaWith(from))
        {
            if (DseCompat.enabled())
            {
                DseCompatRefusals.refused(SCHEMA_PUSH_IGNORED);
                noSpamLogger.getStatement("Ignoring the schema pushes of nodes this node exchanges no schema with (first: {}): " +
                                          "in the DSE modes a DSE node's schema change does not reach this node", 10, TimeUnit.MINUTES)
                            .warn(from);
            }
            else
            {
                logger.info("Ignoring the schema pushed by {}, a node this node exchanges no schema with", from);
            }
            return;
        }
        if (isResetRequested())
            return;
        try
        {
            applyMutations(mutations, false);
        }
        catch (GossipMetadataPublisher.FencedException e)
        {
            logger.info("Not applying the schema pushed by {} while the metadata service is being initialized", from);
        }
        catch (RuntimeException e)
        {
            logger.error("Unable to apply the schema pushed by {}", from, e);
        }
    }

    /**
     * Writes the rows of a keyspace whose definition the schema holds without rows in the schema tables, as the
     * replicated system keyspaces on the seed that founds a ring, and publishes the schema they give.
     *
     * @return the published metadata, or null if the log has enacted an epoch
     */
    ClusterMetadata writeRows(KeyspaceMetadata keyspace, long timestamp)
    {
        return applyMutations(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)), timestamp), false);
    }

    /**
     * At a start outside the DSE modes of a node upgraded from DSE, writes the rows that bring the replicated system
     * keyspaces, kept as DSE defined them in the DSE modes, to this release's definitions: the tables and columns they
     * lack; their replication, compaction and what only DSE has in them stay. The rows of the schema tables tell what is
     * missing, as the gossip-mode schema holds tables without rows. A start writes them again when rows with later
     * timestamps than the definitions' keep other values.
     */
    public void writeSystemKeyspacesAfterDse()
    {
        StorageCompatibilityMode source = UpgradeSourceRecord.atStartup();
        if (DseCompat.enabled() || source == null || !source.isDse())
            return;

        // the replay of the commit log restores what an interrupted start wrote, after this one loaded the schema
        if (!DistributedSchema.fromSystemTables().equals(ClusterMetadata.current().schema))
            reloadLocalSchema();

        ClusterMetadata onDisk = new ClusterMetadata(DatabaseDescriptor.getPartitioner(),
                                                     Directory.EMPTY,
                                                     new DistributedSchema(SchemaKeyspace.fetchNonSystemKeyspaces()));
        List<Mutation> mutations = new ArrayList<>();
        for (Pair<KeyspaceMetadata, Long> keyspace : DistributedSchema.distributedKeyspacesWithGeneration())
        {
            Keyspaces updated = SchemaTransformations.updateSystemKeyspace(keyspace.left, keyspace.right).apply(onDisk);
            mutations.addAll(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(onDisk.schema.getKeyspaces(), updated), keyspace.right));
        }
        if (mutations.isEmpty())
            return;
        logger.info("Updating the replicated system keyspaces {}, whose definitions came from DSE", SchemaKeyspace.affectedKeyspaces(mutations));
        if (applyMutations(mutations, false) != null)
            unpushedSystemKeyspaceRows = mutations;
    }

    /**
     * Pushes the rows this start wrote with {@link #writeSystemKeyspacesAfterDse} to the live peers, which otherwise pull
     * them only after the migration delay: once gossip has settled, as nobody was live when they were written.
     */
    public void pushSystemKeyspacesAfterDse()
    {
        List<Mutation> mutations = unpushedSystemKeyspaceRows;
        unpushedSystemKeyspaceRows = Collections.emptyList();
        if (!mutations.isEmpty())
            Stage.MIGRATION.submit(() -> pushSchemaMutations(mutations));
    }

    /**
     * Applies schema mutations of a peer: all of them, or none if any of the keyspaces they change fails to load.
     *
     * @return the published metadata, or null if the log has enacted an epoch
     */
    @VisibleForTesting
    ClusterMetadata applyMutations(Collection<Mutation> mutations, boolean replace)
    {
        ClusterMetadata published = publisher.get().runBlocking(p -> {
            p.checkFence();
            ClusterMetadata current = ClusterMetadata.current();
            if (!isGossipMode(current))
                return null;

            Set<String> affected = SchemaKeyspace.affectedKeyspaces(mutations);
            Keyspaces updated = SchemaKeyspace.fetchKeyspaces(affected, mutations, replace);
            Set<String> removed = affected.stream().filter(name -> !updated.containsKeyspace(name)).collect(Collectors.toSet());
            Keyspaces before = replace ? Keyspaces.none() : current.schema.getKeyspaces();
            Keyspaces after = before.withAddedOrReplaced(updated).without(removed);
            validateLoading(Keyspaces.diff(current.schema.getKeyspaces(), after));
            DistributedSchema schema = DistributedSchema.fromSystemTables(after, SchemaKeyspace.calculateSchemaDigest(mutations, replace));
            // the rows may still hold what the schema doesn't show, such as the tombstones of a drop
            if (schema.getVersion().equals(current.schema.getVersion()) && schema.getKeyspaces().equals(current.schema.getKeyspaces()))
                return p.writeWithoutPublishing(() -> write(p, mutations, replace)) ? current : null;
            logger.info("Applying schema change due to received mutations: {} -> {}", current.schema.getVersion(), schema.getVersion());
            return p.publish(schema, () -> write(p, mutations, replace));
        });
        if (published != null)
            markLocalVersionReceived(published.schema.getVersion());
        return published;
    }

    /**
     * Runs the checks that loading the tables and views a change creates or alters runs: the lookup of their index
     * classes, as creating the indexes looks them up, and the checks of the altered tables and views (see
     * {@link org.apache.cassandra.schema.TableMetadataRef#set}). The tables aren't validated as a statement validates
     * them, nor the keyspaces' replication: that validation holds the rules of the statements, which existing schema may
     * not meet, and this node's view of the cluster.
     */
    private static void validateLoading(Keyspaces.KeyspacesDiff diff)
    {
        for (KeyspaceMetadata keyspace : diff.created)
            keyspace.tables.forEach(GossipSchemaCoordinator::validateIndexClasses);
        for (KeyspaceMetadata.KeyspaceDiff keyspace : diff.altered)
        {
            keyspace.tables.created.forEach(GossipSchemaCoordinator::validateIndexClasses);
            keyspace.tables.altered.forEach(table -> validateIndexClasses(table.after));
            keyspace.tables.altered.forEach(table -> table.after.validateCompatibility(table.before));
            keyspace.views.altered.forEach(view -> view.after.metadata.validateCompatibility(view.before.metadata));
        }
    }

    private static void validateIndexClasses(TableMetadata table)
    {
        table.indexes.forEach(SecondaryIndexManager::validateIndexClass);
    }

    /**
     * The rows of the schema tables as mutations, for a pull response or a push of the whole schema: none while this
     * node's schema is being replaced by a peer's.
     */
    public Collection<Mutation> schemaMutations()
    {
        if (isResetRequested())
            return Collections.emptyList();
        return publisher.get().runBlocking(p -> SchemaKeyspace.convertSchemaToMutations());
    }

    /**
     * Reads the schema from the schema tables again.
     */
    public void reloadLocalSchema()
    {
        publisher.get().runBlocking(p -> {
            p.checkFence();
            return p.publish(DistributedSchema.fromSystemTables(), () -> {});
        });
    }

    /**
     * Replaces this node's schema with the first schema pulled from a peer, waiting up to the given time for it; the
     * schemas pulled with it are merged after it, and if it can't be applied, the reset fails and they are merged into
     * the local schema. A reset that gets no schema in that time is given up; one whose schema is being applied when
     * the time runs out gets as long again, and may still replace the local schema if that runs out too. Without
     * another live node it is refused.
     */
    public void resetLocalSchema(long waitMillis)
    {
        if (Gossiper.instance.getLiveMembers().stream().allMatch(endpoint -> FBUtilities.getBroadcastAddressAndPort().equals(endpoint)))
            throw new InvalidRequestException("Cannot reset local schema when there are no other live nodes");

        Future<Void> reset = requestReset();
        try
        {
            if (!reset.await(waitMillis, TimeUnit.MILLISECONDS))
            {
                if (reset.cancel(false))
                    throw new RuntimeException("Schema reset failed - no schema received from other nodes");
                if (!reset.await(waitMillis, TimeUnit.MILLISECONDS))
                    throw new RuntimeException("Schema reset timed out - " + STILL_APPLYING);
            }
        }
        catch (InterruptedException e)
        {
            boolean applying = !reset.cancel(false) && !reset.isDone();
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to reset schema - the thread has been interrupted" + (applying ? "; " + STILL_APPLYING : ""));
        }
        if (reset.cause() != null)
            throw new RuntimeException("Schema reset failed - the schema received from other nodes can't be applied", reset.cause());
    }

    /**
     * Requests that the first schema pulled from a peer replaces this node's; the returned future fails if that schema
     * can't be applied. Cancelling it gives the reset up, unless that schema is already being applied; overlapping
     * callers share it.
     */
    @VisibleForTesting
    Future<Void> requestReset()
    {
        synchronized (this)
        {
            if (!isResetRequested())
            {
                AsyncPromise<Void> promise = new AsyncPromise<>();
                // a given-up reset follows the peers' versions against the local one again
                promise.addListener(() -> {
                    if (promise.isCancelled())
                        reset();
                });
                requestedReset = promise;
                reset();
            }
            return requestedReset;
        }
    }

    private boolean isResetRequested()
    {
        AsyncPromise<Void> reset = requestedReset;
        return reset != null && !reset.isCancelled();
    }

    private synchronized UUID schemaVersion()
    {
        return isResetRequested() ? SchemaConstants.emptyVersion : Schema.instance.getVersion();
    }

    private void applyPulled(InetAddressAndPort from, Collection<Mutation> mutations)
    {
        AsyncPromise<Void> reset = requestedReset;
        if (reset == null || mutations.isEmpty() || !reset.setUncancellableExclusive())
        {
            // merged after the schema replacing this node's, if another response is applying it
            if (reset != null && !mutations.isEmpty())
                reset.awaitUninterruptibly();
            applyMutations(mutations, false);
            return;
        }

        try
        {
            applyMutations(mutations, true);
        }
        catch (Throwable t)
        {
            requestedReset = null;
            reset.setFailure(t);
            throw t;
        }
        requestedReset = null;
        reset.setSuccess(null);
    }

    /*
     * Following the schema versions of the peers (MigrationCoordinator)
     */

    @Override
    public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
    {
        if (state != ApplicationState.SCHEMA || endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) || !isGossipMode(ClusterMetadata.current()))
            return;
        EndpointState epState = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        if (epState == null || Gossiper.instance.isDeadState(epState))
            return;
        if (ClusterMetadata.current().directory.peerId(endpoint) != null || isJoiningApacheNode(endpoint))
            reportEndpointVersion(endpoint, UUID.fromString(value.value));
    }

    @Override
    public void onAlive(InetAddressAndPort endpoint, EndpointState state)
    {
        synchronized (this)
        {
            removedEndpoints.remove(endpoint);
        }
        reportAgain(endpoint, state);
    }

    @Override
    public void onRestart(InetAddressAndPort endpoint, EndpointState state)
    {
        reportAgain(endpoint, state);
    }

    @Override
    public void onRemove(InetAddressAndPort endpoint)
    {
        removeAndIgnoreEndpoint(endpoint);
    }

    /**
     * A peer of an earlier release that comes back alive or restarts may have missed schema changes this node pushed:
     * its schema version is followed again as if newly reported, so that it is pulled from and, if it still differs,
     * gets the whole schema pushed. A peer of this release is reported if its version isn't followed yet, as for a
     * peer that comes alive after this node started following, whose version gossip doesn't report as a change.
     */
    private void reportAgain(InetAddressAndPort endpoint, EndpointState state)
    {
        if (!isGossipMode(ClusterMetadata.current()))
            return;
        VersionedValue schema = state.getApplicationState(ApplicationState.SCHEMA);
        if (schema == null)
            return;
        synchronized (this)
        {
            if (!isEarlierRelease(endpoint) && endpointVersions.containsKey(endpoint))
                return;
            removeEndpointFromVersion(endpoint, endpointVersions.remove(endpoint));
            fullPushes.remove(endpoint);
        }
        reportEndpointVersion(endpoint, UUID.fromString(schema.value));
    }

    // A fresh Apache 5.0 node started with join_ring=false can already have system_auth. It cannot pull
    // from 6.0 and isn't a source for us to pull from until it joins the ring.
    private static boolean isJoiningApacheNode(InetAddressAndPort endpoint)
    {
        return SchemaKeyspace.layoutMode() == StorageCompatibilityMode.CASSANDRA_5
               && Objects.equals(MessagingService.instance().versions.getRawIfKnown(endpoint), MessagingService.VERSION_50)
               && Gossiper.instance.isGossipOnlyMember(endpoint);
    }

    /**
     * Pulls unreceived schema versions, retries missed pushes to Apache nodes and starts following
     * their schema versions once they join the ring.
     */
    @VisibleForTesting
    void checkPeers()
    {
        if (!isGossipMode(ClusterMetadata.current()))
            return;
        pullUnreceivedSchemaVersions();
        if (SchemaKeyspace.layoutMode() == StorageCompatibilityMode.CASSANDRA_5)
        {
            for (InetAddressAndPort endpoint : Gossiper.instance.getLiveMembers())
            {
                // A node can join without changing the schema version it gossips.
                if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) ||
                    !Objects.equals(MessagingService.instance().versions.getRawIfKnown(endpoint), MessagingService.VERSION_50) ||
                    currentVersion(endpoint) != null)
                    continue;
                EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
                if (state != null)
                    reportAgain(endpoint, state);
            }
        }
    }

    @VisibleForTesting
    synchronized void pullUnreceivedSchemaVersions()
    {
        logger.debug("Pulling unreceived schema versions...");
        for (VersionInfo info : versionInfo.values())
        {
            if (info.wasReceived())
                retryApachePush(info);
            else if (info.outstandingRequests.isEmpty())
                maybePullSchema(info);
        }
    }

    // Apache 5.0 won't pull from this release. If it missed a push while alive, it keeps gossiping
    // the same version, so there is no new report to trigger another push.
    private void retryApachePush(VersionInfo info)
    {
        if (SchemaKeyspace.layoutMode() != StorageCompatibilityMode.CASSANDRA_5 || info.version.equals(schemaVersion()))
            return;

        for (InetAddressAndPort endpoint : info.endpoints)
        {
            if (Objects.equals(MessagingService.instance().versions.getRawIfKnown(endpoint), MessagingService.VERSION_50))
            {
                fullPushes.remove(endpoint);
                maybePushFullSchema(endpoint, info.version);
            }
        }
    }

    private synchronized Future<Void> maybePullSchema(VersionInfo info)
    {
        if (!isGossipMode(ClusterMetadata.current()) || info.endpoints.isEmpty() || info.wasReceived() || !shouldPullSchema(info.version))
            return FINISHED_FUTURE;

        if (info.outstandingRequests.size() >= maxOutstandingVersionRequests)
            return FINISHED_FUTURE;

        for (int i = 0, isize = info.requestQueue.size(); i < isize; i++)
        {
            InetAddressAndPort endpoint = info.requestQueue.remove();
            if (!info.endpoints.contains(endpoint))
                continue;

            if (shouldPullFromEndpoint(endpoint) && !info.version.equals(rejectedVersions.get(endpoint)) && info.outstandingRequests.add(endpoint))
                return scheduleSchemaPull(endpoint, info);

            info.requestQueue.offer(endpoint);
        }

        // no suitable endpoints were found, the periodic task will check again
        return FINISHED_FUTURE;
    }

    private boolean shouldPullSchema(UUID version)
    {
        UUID localSchemaVersion = schemaVersion();
        return localSchemaVersion != null && !localSchemaVersion.equals(version);
    }

    private boolean shouldPullFromEndpoint(InetAddressAndPort endpoint)
    {
        if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) || Gossiper.instance.getEndpointStateForEndpoint(endpoint) == null)
            return false;
        if (!exchangesSchemaWith(endpoint))
        {
            logger.debug("Not pulling schema from {} because their schema format is incompatible", endpoint);
            return false;
        }
        return !Gossiper.instance.isGossipOnlyMember(endpoint);
    }

    /**
     * Whether this node exchanges schema with {@code endpoint}. DataStax nodes from 5.0 on exchange schema,
     * as do Apache Cassandra 5.0 nodes while this node keeps their schema table layouts. DataStax 4.0 has no
     * column_masks table and cannot read schema mutations that change it. DataStax 5.0 exchanges no schema
     * with it either.
     */
    public static boolean exchangesSchemaWith(InetAddressAndPort endpoint)
    {
        Integer version = MessagingService.instance().versions.getRawIfKnown(endpoint);
        return version != null && exchangesSchemaWith(version);
    }

    private static boolean exchangesSchemaWith(int version)
    {
        return MessagingService.isDataStax50OrLater(version)
               || (version == MessagingService.VERSION_50 && SchemaKeyspace.layoutMode() == StorageCompatibilityMode.CASSANDRA_5);
    }

    /**
     * Whether {@code endpoint} exchanges schema with this node and runs a release before this one.
     */
    private static boolean isEarlierRelease(InetAddressAndPort endpoint)
    {
        Integer version = MessagingService.instance().versions.getRawIfKnown(endpoint);
        return version != null && exchangesSchemaWith(version) && !MessagingService.isVersion60OrLater(version);
    }

    private boolean shouldPullImmediately()
    {
        return SchemaConstants.emptyVersion.equals(schemaVersion()) || ManagementFactory.getRuntimeMXBean().getUptime() < MIGRATION_DELAY.getInt();
    }

    private synchronized boolean shouldApplySchemaFor(VersionInfo info)
    {
        return !info.wasReceived() && !Objects.equals(schemaVersion(), info.version);
    }

    /**
     * Whether the operator excluded the endpoint or its schema version from the schema check.
     */
    boolean isIgnored(InetAddressAndPort endpoint, @Nullable UUID version)
    {
        return ignoredEndpoints.contains(endpoint) || (version != null && ignoredVersions.contains(version));
    }

    @VisibleForTesting
    synchronized Future<Void> reportEndpointVersion(InetAddressAndPort endpoint, UUID version)
    {
        if (isIgnored(endpoint, version))
        {
            removeEndpointFromVersion(endpoint, endpointVersions.remove(endpoint));
            return FINISHED_FUTURE;
        }

        if (isJoiningApacheNode(endpoint))
        {
            // The first Apache node may reuse an address after removenode.
            removedEndpoints.remove(endpoint);
            maybePushFullSchema(endpoint, version);
            return FINISHED_FUTURE;
        }
        if (removedEndpoints.contains(endpoint))
            return FINISHED_FUTURE;

        UUID current = endpointVersions.put(endpoint, version);
        if (current != null && current.equals(version))
            return FINISHED_FUTURE;

        if (!version.equals(rejectedVersions.get(endpoint)))
            rejectedVersions.remove(endpoint);
        VersionInfo info = versionInfo.computeIfAbsent(version, VersionInfo::new);
        if (Objects.equals(schemaVersion(), version))
            info.markReceived();
        else
            info.requestQueue.addFirst(endpoint);
        info.endpoints.add(endpoint);

        // disassociate this endpoint from its (now) previous schema version
        removeEndpointFromVersion(endpoint, current);

        Future<Void> pull = maybePullSchema(info);
        if (info.wasReceived())
            maybePushFullSchema(endpoint, version);
        return pull;
    }

    private synchronized void removeEndpointFromVersion(InetAddressAndPort endpoint, UUID version)
    {
        if (version == null)
            return;

        VersionInfo info = versionInfo.get(version);
        if (info == null)
            return;

        info.endpoints.remove(endpoint);
        if (info.endpoints.isEmpty())
            versionInfo.remove(version);
    }

    /**
     * Forgets the versions followed so far, and follows those the live peers gossip.
     */
    synchronized void reset()
    {
        endpointVersions.clear();
        // so that a pull in flight isn't sent again when it fails
        for (VersionInfo info : versionInfo.values())
            info.endpoints.clear();
        versionInfo.clear();
        for (InetAddressAndPort endpoint : Gossiper.instance.getLiveMembers())
        {
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                continue;
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            VersionedValue schema = state == null ? null : state.getApplicationState(ApplicationState.SCHEMA);
            if (schema != null)
                reportEndpointVersion(endpoint, UUID.fromString(schema.value));
        }
    }

    synchronized void removeAndIgnoreEndpoint(InetAddressAndPort endpoint)
    {
        removedEndpoints.add(endpoint);
        endpointVersions.remove(endpoint);
        for (UUID version : ImmutableSet.copyOf(versionInfo.keySet()))
            removeEndpointFromVersion(endpoint, version);
        fullPushes.remove(endpoint);
        rejectedVersions.remove(endpoint);
    }

    private Future<Void> scheduleSchemaPull(InetAddressAndPort endpoint, VersionInfo info)
    {
        FutureTask<Void> task = new FutureTask<>(() -> pullSchema(endpoint, new Callback(endpoint, info)));

        // An earlier release may never push to us. Pull its changes and send it any it missed without
        // waiting for the migration delay.
        if (isEarlierRelease(endpoint) || shouldPullImmediately())
        {
            if (lastPullFailures.contains(endpoint))
                ScheduledExecutors.nonPeriodicTasks.schedule(() -> submitToMigrationIfNotShutdown(task), PULL_BACKOFF_INTERVAL_MS, TimeUnit.MILLISECONDS);
            else
                submitToMigrationIfNotShutdown(task);
        }
        else
        {
            ScheduledExecutors.nonPeriodicTasks.schedule(() -> submitToMigrationIfNotShutdown(task), MIGRATION_DELAY.getInt(), TimeUnit.MILLISECONDS);
        }

        return task;
    }

    private static void submitToMigrationIfNotShutdown(Runnable task)
    {
        try
        {
            if (!Stage.MIGRATION.executor().isShutdown())
                Stage.MIGRATION.execute(task);
        }
        catch (RejectedExecutionException ex)
        {
            logger.info("Skipped scheduled pulling schema from other nodes: the MIGRATION executor service has been shutdown.");
        }
    }

    private class Callback implements RequestCallback<Collection<Mutation>>
    {
        final InetAddressAndPort endpoint;
        final VersionInfo info;

        Callback(InetAddressAndPort endpoint, VersionInfo info)
        {
            this.endpoint = endpoint;
            this.info = info;
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailure failure)
        {
            pullComplete(endpoint, info, false);
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }

        @Override
        public void onResponse(Message<Collection<Mutation>> message)
        {
            response(message.payload);
        }

        Future<Void> response(Collection<Mutation> mutations)
        {
            synchronized (info)
            {
                if (shouldApplySchemaFor(info))
                {
                    try
                    {
                        applyPulled(endpoint, mutations);
                    }
                    catch (GossipMetadataPublisher.FencedException e)
                    {
                        logger.info("Not applying the schema pulled from {} while the metadata service is being initialized", endpoint);
                        return pullComplete(endpoint, info, false);
                    }
                    catch (RuntimeException e)
                    {
                        logger.error("Unable to merge schema from {}; not pulling schema version {} from it again", endpoint, info.version, e);
                        rejected(endpoint, info.version);
                        return pullComplete(endpoint, info, false);
                    }
                }
                Future<Void> next = pullComplete(endpoint, info, true);
                UUID current = currentVersion(endpoint);
                if (current != null)
                    maybePushFullSchema(endpoint, current);
                // also to the other peers that still report the version, as those of an earlier release don't pull from
                // this node
                for (InetAddressAndPort peer : new HashSet<>(info.endpoints))
                {
                    if (!peer.equals(endpoint) && info.version.equals(currentVersion(peer)))
                        maybePushFullSchema(peer, info.version);
                }
                return next;
            }
        }

        @Override
        public boolean trackLatencyForSnitch(Verb responseVerb, boolean isTimeout)
        {
            return false;
        }
    }

    @VisibleForTesting
    synchronized UUID rejectedVersion(InetAddressAndPort endpoint)
    {
        return rejectedVersions.get(endpoint);
    }

    private synchronized void rejected(InetAddressAndPort endpoint, UUID version)
    {
        if (version.equals(endpointVersions.get(endpoint)))
            rejectedVersions.put(endpoint, version);
    }

    private synchronized UUID currentVersion(InetAddressAndPort endpoint)
    {
        return endpointVersions.get(endpoint);
    }

    private void pullSchema(InetAddressAndPort endpoint, RequestCallback<Collection<Mutation>> callback)
    {
        if (!Gossiper.instance.isAlive(endpoint))
        {
            noSpamLogger.warn("Can't send schema pull request: node {} is down.", endpoint);
            callback.onFailure(endpoint, RequestFailure.UNKNOWN);
            return;
        }

        // the endpoint may have restarted with another release since the pull was scheduled
        if (!shouldPullFromEndpoint(endpoint))
        {
            logger.info("Skipped sending a schema pull request: node {} doesn't exchange schema with this node now.", endpoint);
            callback.onFailure(endpoint, RequestFailure.UNKNOWN);
            return;
        }

        logger.info("Sending schema pull request to {}", endpoint);
        messaging.sendWithCallback(Message.out(Verb.SCHEMA_PULL_REQ, NoPayload.noPayload), endpoint, callback);
    }

    private synchronized Future<Void> pullComplete(InetAddressAndPort endpoint, VersionInfo info, boolean wasSuccessful)
    {
        if (wasSuccessful)
        {
            info.markReceived();
            lastPullFailures.remove(endpoint);
        }
        else
        {
            lastPullFailures.add(endpoint);
        }

        info.outstandingRequests.remove(endpoint);
        info.requestQueue.add(endpoint);
        return maybePullSchema(info);
    }

    /**
     * Pushes the whole schema to a peer of an earlier release whose schema version still differs from this node's once
     * this node has its schema, once for each pair of versions between periodic checks.
     */
    private void maybePushFullSchema(InetAddressAndPort endpoint, UUID version)
    {
        UUID local = schemaVersion();
        if (local.equals(version) || SchemaConstants.emptyVersion.equals(local) || !isEarlierRelease(endpoint) || !Gossiper.instance.isAlive(endpoint))
            return;
        synchronized (this)
        {
            Pair<UUID, UUID> versions = Pair.create(version, local);
            if (versions.equals(fullPushes.put(endpoint, versions)))
                return;
        }
        Stage.MIGRATION.submit(() -> {
            Collection<Mutation> mutations = schemaMutations();
            if (mutations.isEmpty())
                return;
            logger.info("Pushing the whole schema (version {}) to {}, whose schema version is {}", local, endpoint, version);
            messaging.send(Message.out(SCHEMA_PUSH_REQ, mutations), endpoint);
        });
    }

    /**
     * Pushes schema mutations to the live peers this node exchanges schema with.
     */
    @VisibleForTesting
    void pushSchemaMutations(Collection<Mutation> schemaMutations)
    {
        Message<Collection<Mutation>> message = Message.out(SCHEMA_PUSH_REQ, schemaMutations);
        for (InetAddressAndPort endpoint : Gossiper.instance.getLiveMembers())
        {
            if (!endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) && exchangesSchemaWith(endpoint))
            {
                logger.debug("Pushing schema mutations to {}: {}", endpoint, schemaMutations);
                messaging.send(message, endpoint);
            }
        }
    }

    /**
     * Marks the local schema version as received, when peers reported it before this node had it.
     */
    synchronized void markLocalVersionReceived(UUID schemaVersion)
    {
        VersionInfo info = versionInfo.get(schemaVersion);
        if (info != null)
            info.markReceived();
    }
}
