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

package org.apache.cassandra.distributed.upgrade;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.autorepair.AutoRepairConfig;
import org.apache.cassandra.repair.autorepair.AutoRepairUtils;
import org.apache.cassandra.service.AutoRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.FBUtilities;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Upgrade test for auto-repair verifying that it runs successfully before and after
 * upgrading from 5.0 to current. The first repair round executes on 5.0 nodes
 * (automatically during startup) and the next rounds after all nodes are upgraded.
 *
 * Upgraded nodes keep their pre-upgrade host IDs until {@code nodetool cms initialize}, which gives them
 * NodeId-derived host IDs. The test verifies that:
 * <ol>
 *   <li>3 repair history entries exist before the upgrade (on 5.0)</li>
 *   <li>Before cms initialize, repair runs under the pre-upgrade host IDs</li>
 *   <li>After a rolling restart through UPGRADING and NONE, with auto-repair paused on every node, cms initialize
 *   moves each node's history (timestamps and force repair flag) and priority to its new host ID</li>
 *   <li>After that, repair runs under the new host IDs and clears the priority and the force repair flag</li>
 * </ol>
 *
 * Auto-repair is started automatically during node startup via
 * {@code StorageService.doAutoRepairSetup()} when the config is enabled.
 * In 5.0, the JVM property {@code cassandra.autorepair.enable=true} is also required.
 */
public class AutoRepairUpgradeTest extends UpgradeTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AutoRepairUpgradeTest.class);

    @Test
    public void testAutoRepairAcrossUpgrade() throws Throwable
    {
        // 5.0 requires this JVM property to enable auto-repair (schema tables, JMX, scheduler).
        // Trunk does not use this property.
        System.setProperty("cassandra.autorepair.enable", "true"); // checkstyle: suppress nearby 'blockSystemPropertyUsage'

        // Maps pre-upgrade host ID -> finish timestamp, captured right before upgrade
        Map<String, Long> preUpgradeTimestamps = new ConcurrentHashMap<>();
        // Maps node number -> pre-upgrade host ID
        Map<Integer, String> preUpgradeHostIds = new ConcurrentHashMap<>();

        new TestCase()
        .nodes(3)
        .singleUpgradeToCurrentFrom(v50)
        .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                              .set("auto_repair",
                                   ImmutableMap.of(
                                   "repair_type_overrides",
                                   ImmutableMap.of(AutoRepairConfig.RepairType.FULL.getConfigName(),
                                                   ImmutableMap.of(
                                                   "initial_scheduler_delay", "60s",
                                                   "enabled", "true",
                                                   "parallel_repair_count", "3",
                                                   "allow_parallel_replica_repair", "true",
                                                   "min_repair_interval", "60s"))))
                              .set("auto_repair.enabled", "true")
                              .set("auto_repair.global_settings.repair_by_keyspace", "true")
                              .set("auto_repair.global_settings.repair_retry_backoff", "5s")
                              .set("auto_repair.repair_task_min_duration", "0s")
                              .set("auto_repair.repair_check_interval", "60s"))
        .setup(cluster -> {
            cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE +
                                 " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};");
            cluster.schemaChange("CREATE TABLE IF NOT EXISTS " + KEYSPACE +
                                 ".tbl (pk int, ck text, v1 int, v2 int, PRIMARY KEY (pk, ck))");

            // Wait for auto-repair to complete on all 5.0 nodes.
            waitForNEntries(cluster, 3);

            assertEquals("Expected repair history for all 3 nodes on 5.0",
                         3, captureFinishTimestamps(cluster).size());
        })
        .runBeforeClusterUpgrade(cluster -> {
            // Wait for any in-flight repair to complete before capturing timestamps.
            waitForNoInFlightRepairs(cluster);
            preUpgradeTimestamps.putAll(captureFinishTimestamps(cluster));
            logger.info("Pre-upgrade timestamps: {}", preUpgradeTimestamps);
            preUpgradeHostIds.putAll(captureLocalHostIds(cluster));
        })
        .runAfterClusterUpgrade(cluster -> {
            // Phase 1: until the upgrade to TCM completes the nodes keep their pre-upgrade host IDs, so the
            // history isn't migrated yet and auto-repair keeps running under those IDs
            assertModes(cluster, "CASSANDRA_5");
            assertEquals("Expected the pre-upgrade host IDs before the upgrade to TCM completes",
                         preUpgradeTimestamps.keySet(), captureFinishTimestamps(cluster).keySet());
            waitForAllTimestampsExceeded(cluster, preUpgradeTimestamps);

            restartThroughUpgradingToNone(cluster);
            // a repair that a restart stopped stays in progress in the history until its node repairs again
            waitForAllTimestampsExceeded(cluster, captureFinishTimestamps(cluster));

            // Phase 2: with auto-repair paused on every node, as the upgrade notes say, completing the upgrade to TCM
            // moves each node's history and priority to its new host ID
            setAutoRepairEnabled(cluster, false);
            waitForNoInFlightRepairs(cluster);
            ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> AutoRepairService.instance.setForceRepairForHosts("full", "127.0.0.2"));
            seedPriority(cluster, Set.of(preUpgradeHostIds.get(3)));
            Map<String, List<Object>> preMigrationHistory = captureHistory(cluster);
            assertEquals(preUpgradeTimestamps.keySet(), preMigrationHistory.keySet());
            assertEquals(true, preMigrationHistory.get(preUpgradeHostIds.get(2)).get(2));

            assertModes(cluster, "NONE");
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            await().atMost(1, TimeUnit.MINUTES)
                   .pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> Collections.disjoint(captureLocalHostIds(cluster).values(), preUpgradeHostIds.values())
                                && Collections.disjoint(captureFinishTimestamps(cluster).keySet(), preUpgradeTimestamps.keySet())
                                && Collections.disjoint(capturePriorityHostIds(cluster), preUpgradeTimestamps.keySet()));
            Map<Integer, String> newHostIds = captureLocalHostIds(cluster);
            Map<String, List<Object>> migratedHistory = captureHistory(cluster);
            logger.info("Pre-migration entries: {}, post-migration entries: {}", preMigrationHistory, migratedHistory);
            assertEquals(Set.copyOf(newHostIds.values()), migratedHistory.keySet());
            for (int node = 1; node <= 3; node++)
                assertEquals("History of node " + node,
                             preMigrationHistory.get(preUpgradeHostIds.get(node)), migratedHistory.get(newHostIds.get(node)));
            assertEquals(Set.of(newHostIds.get(3)), capturePriorityHostIds(cluster));

            // Phase 3: repair runs under the new host IDs and clears the priority and the force repair flag
            Map<String, Long> migratedTimestamps = captureFinishTimestamps(cluster);
            setAutoRepairEnabled(cluster, true);
            waitForAllTimestampsExceeded(cluster, migratedTimestamps);
            Map<String, List<Object>> postRepairHistory = captureHistory(cluster);
            assertEquals("Post-repair entries should use same host IDs as migrated",
                         migratedTimestamps.keySet(), postRepairHistory.keySet());
            for (List<Object> entry : postRepairHistory.values())
                assertEquals("Force repair flag should be cleared after repair: " + postRepairHistory, false, entry.get(2));
            Set<String> postRepairPriorityIds = capturePriorityHostIds(cluster);
            assertTrue("Priority set should be empty after post-upgrade repair completes, but was: " + postRepairPriorityIds,
                       postRepairPriorityIds.isEmpty());
        })
        .run();
    }

    @Test
    public void testPriorityAndReplicaChecksUseUpgradedHostIds() throws Throwable
    {
        System.setProperty("cassandra.autorepair.enable", "true"); // checkstyle: suppress nearby 'blockSystemPropertyUsage'

        new TestCase()
        .nodes(3)
        .singleUpgradeToCurrentFrom(v50)
        .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                              .set("auto_repair",
                                   ImmutableMap.of(
                                   "repair_type_overrides",
                                   ImmutableMap.of(AutoRepairConfig.RepairType.FULL.getConfigName(),
                                                   ImmutableMap.of(
                                                   "initial_scheduler_delay", "1h",
                                                   "enabled", "true",
                                                   "parallel_repair_count", "3",
                                                   "allow_parallel_replica_repair", "false"))))
                              .set("auto_repair.enabled", "true")
                              .set("auto_repair.repair_check_interval", "1h"))
        .setup(cluster -> {})
        .runAfterClusterUpgrade(cluster -> {
            IInvokableInstance node1 = (IInvokableInstance) cluster.get(1);
            // until cms initialize the scheduler takes the history under the pre-upgrade host ids as the cluster's
            long start = System.currentTimeMillis();
            insertHistory(cluster, hostId(node1, 1), start - 300_000, start - 290_000);
            insertHistory(cluster, hostId(node1, 2), start - 200_000, start - 190_000);
            insertHistory(cluster, hostId(node1, 3), start - 100_000, start - 90_000);
            assertEquals("MY_TURN", myTurnToRunRepair(node1));
            assertEquals("NOT_MY_TURN", myTurnToRunRepair((IInvokableInstance) cluster.get(2)));
            cluster.coordinator(1).execute("TRUNCATE system_distributed.auto_repair_history", ConsistencyLevel.ALL);

            // until cms initialize the nodes keep their pre-upgrade host ids, which the priority is written under
            String preUpgradeHostId3 = hostId(node1, 3);
            node1.runOnInstance(() -> AutoRepairService.instance.setRepairPriorityForHosts(AutoRepairConfig.RepairType.FULL.toString(), "127.0.0.3"));
            assertEquals(Set.of(preUpgradeHostId3), capturePriorityHostIds(cluster));
            assertEquals(Set.of("/127.0.0.3:7012"),
                         node1.callOnInstance(() -> AutoRepairUtils.getPriorityHosts(AutoRepairConfig.RepairType.FULL)
                                                                   .stream()
                                                                   .map(Object::toString)
                                                                   .collect(Collectors.toSet())));

            restartThroughUpgradingToNone(cluster);
            setAutoRepairEnabled(cluster, false);
            assertModes(cluster, "NONE");
            node1.nodetoolResult("cms", "initialize").asserts().success();
            assertNotEquals(preUpgradeHostId3, hostId(node1, 3));
            awaitInitialized(cluster);
            setAutoRepairEnabled(cluster, true);

            // node3's priority moves to its new host id, and node2's is written under its new one
            node1.runOnInstance(() -> AutoRepairService.instance.setRepairPriorityForHosts(AutoRepairConfig.RepairType.FULL.toString(), "127.0.0.2"));
            await().atMost(1, TimeUnit.MINUTES)
                   .untilAsserted(() -> assertEquals(Set.of(hostId(node1, 2), hostId(node1, 3)), capturePriorityHostIds(cluster)));

            // node3 is repairing and node1 has the oldest finished repair
            cluster.coordinator(1).execute("TRUNCATE system_distributed.auto_repair_priority", ConsistencyLevel.ALL);
            long now = System.currentTimeMillis();
            insertHistory(cluster, hostId(node1, 1), now - 300_000, now - 290_000);
            insertHistory(cluster, hostId(node1, 2), now - 200_000, now - 190_000);
            insertHistory(cluster, hostId(node1, 3), now - 1_000, now - 100_000);
            assertEquals("NOT_MY_TURN", myTurnToRunRepair(node1));

            // with every keyspace at RF 1, node1 shares no range with node3
            for (String keyspace : new String[]{ "system_distributed", "system_auth", KEYSPACE })
                cluster.schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            assertEquals("MY_TURN", myTurnToRunRepair(node1));
        })
        .run();
    }

    /** Restarts every node in UPGRADING, then in NONE: the upgrade procedure initializes the CMS with every node in NONE. */
    private static void restartThroughUpgradingToNone(UpgradeableCluster cluster) throws Throwable
    {
        for (String mode : new String[]{ "UPGRADING", "NONE" })
        {
            for (int node = 1; node <= cluster.size(); node++)
            {
                cluster.get(node).shutdown().get();
                cluster.get(node).config().set("storage_compatibility_mode", mode);
                cluster.get(node).startup();
            }
            assertModes(cluster, mode);
        }
    }

    /**
     * Waits until every node has applied the initialization of the cluster metadata service, INITIALIZE_CMS, which
     * comes after PRE_INITIALIZE_CMS at Epoch.FIRST.
     */
    private static void awaitInitialized(UpgradeableCluster cluster)
    {
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> cluster.stream().allMatch(node -> ((IInvokableInstance) node).callOnInstance(
                   () -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST))));
    }

    private static void assertModes(UpgradeableCluster cluster, String mode)
    {
        for (int node = 1; node <= cluster.size(); node++)
            assertEquals("Storage compatibility mode of node " + node, mode, storageCompatibilityMode(cluster.get(node)));
    }

    private static String myTurnToRunRepair(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> AutoRepairUtils.myTurnToRunRepair(AutoRepairConfig.RepairType.FULL,
                                                                               StorageService.instance.getHostIdForEndpoint(FBUtilities.getBroadcastAddressAndPort()))
                                                            .name());
    }

    private static String hostId(IInvokableInstance instance, int node)
    {
        return instance.callOnInstance(() -> StorageService.instance.getHostIdForEndpoint(InetAddressAndPort.getByNameUnchecked("127.0.0." + node)).toString());
    }

    private static void insertHistory(UpgradeableCluster cluster, String hostId, long startTs, long finishTs)
    {
        cluster.coordinator(1).execute(
            String.format("INSERT INTO system_distributed.auto_repair_history (repair_type, host_id, repair_start_ts, repair_finish_ts) VALUES ('%s', %s, %d, %d)",
                          AutoRepairConfig.RepairType.FULL.toString(), hostId, startTs, finishTs),
            ConsistencyLevel.ALL);
    }

    // what nodetool setautorepairconfig -t full enabled <enabled> does, which the in-JVM nodetool can't run
    private static void setAutoRepairEnabled(UpgradeableCluster cluster, boolean enabled)
    {
        for (int node = 1; node <= cluster.size(); node++)
            ((IInvokableInstance) cluster.get(node)).runOnInstance(() -> AutoRepairService.instance.setAutoRepairEnabled("full", enabled));
    }

    private void seedPriority(UpgradeableCluster cluster, Set<String> hostIds)
    {
        cluster.coordinator(1).execute(
            String.format("INSERT INTO system_distributed.auto_repair_priority (repair_type, repair_priority) VALUES ('%s', {%s})",
                          AutoRepairConfig.RepairType.FULL.toString(), String.join(", ", hostIds)),
            ConsistencyLevel.QUORUM);
    }

    private Map<Integer, String> captureLocalHostIds(UpgradeableCluster cluster)
    {
        Map<Integer, String> hostIds = new HashMap<>();
        for (int node = 1; node <= cluster.size(); node++)
            hostIds.put(node, cluster.get(node).executeInternal("SELECT host_id FROM system.local")[0][0].toString());
        return hostIds;
    }

    // host ID -> [repair_start_ts, repair_finish_ts, force_repair]
    private Map<String, List<Object>> captureHistory(UpgradeableCluster cluster)
    {
        Object[][] rows = cluster.coordinator(1).execute(
            String.format("SELECT host_id, repair_start_ts, repair_finish_ts, force_repair FROM system_distributed.auto_repair_history WHERE repair_type='%s'",
                          AutoRepairConfig.RepairType.FULL.toString()),
            ConsistencyLevel.QUORUM);
        Map<String, List<Object>> history = new HashMap<>();
        for (Object[] row : rows)
            history.put(row[0].toString(), Arrays.asList(row[1], row[2], Boolean.TRUE.equals(row[3])));
        return history;
    }

    private void waitForNEntries(UpgradeableCluster cluster, int expected)
    {
        await().atMost(5, TimeUnit.MINUTES)
               .pollInterval(2, TimeUnit.SECONDS)
               .until(() -> captureFinishTimestamps(cluster).size() >= expected);
    }

    private void waitForAllTimestampsExceeded(UpgradeableCluster cluster, Map<String, Long> baseline)
    {
        await().atMost(5, TimeUnit.MINUTES)
               .pollInterval(2, TimeUnit.SECONDS)
               .until(() -> {
                   Map<String, Long> current = captureFinishTimestamps(cluster);
                   if (current.size() < baseline.size())
                       return false;
                   for (Map.Entry<String, Long> entry : baseline.entrySet())
                   {
                       Long currentTs = current.get(entry.getKey());
                       if (currentTs == null || currentTs <= entry.getValue())
                           return false;
                   }
                   return true;
               });
    }

    private Set<String> capturePriorityHostIds(UpgradeableCluster cluster)
    {
        Object[][] rows = cluster.coordinator(1).execute(
            String.format("SELECT repair_priority FROM system_distributed.auto_repair_priority WHERE repair_type='%s'",
                          AutoRepairConfig.RepairType.FULL.toString()),
            ConsistencyLevel.QUORUM);
        if (rows.length == 0 || rows[0][0] == null)
            return Set.of();
        @SuppressWarnings("unchecked")
        Set<UUID> uuids = (Set<UUID>) rows[0][0];
        return uuids.stream().map(UUID::toString).collect(Collectors.toSet());
    }

    private void waitForNoInFlightRepairs(UpgradeableCluster cluster)
    {
        await().atMost(2, TimeUnit.MINUTES)
               .pollInterval(1, TimeUnit.SECONDS)
               .until(() -> {
                   Object[][] rows = cluster.coordinator(1).execute(
                       String.format("SELECT host_id, repair_start_ts, repair_finish_ts FROM system_distributed.auto_repair_history WHERE repair_type='%s'",
                                     AutoRepairConfig.RepairType.FULL.toString()),
                       ConsistencyLevel.QUORUM);
                   for (Object[] row : rows)
                   {
                       long startTs = ((Date) row[1]).getTime();
                       long finishTs = ((Date) row[2]).getTime();
                       if (startTs > finishTs)
                           return false; // repair still in flight
                   }
                   return true;
               });
    }

    private Map<String, Long> captureFinishTimestamps(UpgradeableCluster cluster)
    {
        Object[][] rows = cluster.coordinator(1).execute(
            String.format("SELECT host_id, repair_finish_ts FROM system_distributed.auto_repair_history WHERE repair_type='%s'",
                          AutoRepairConfig.RepairType.FULL.toString()),
            ConsistencyLevel.QUORUM);
        Map<String, Long> timestamps = new HashMap<>();
        for (Object[] row : rows)
        {
            String hostId = row[0].toString();
            long finishTs = ((Date) row[1]).getTime();
            timestamps.put(hostId, finishTs);
        }
        return timestamps;
    }
}
