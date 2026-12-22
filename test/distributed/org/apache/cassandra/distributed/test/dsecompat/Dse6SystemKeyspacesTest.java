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

package org.apache.cassandra.distributed.test.dsecompat;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Collection;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.schema.SchemaPullVerbHandler;
import org.apache.cassandra.tcm.migration.GossipSchemaCoordinator;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * No schema crosses between a node in the DSE 6 mode and an old node: a schema pull of the HCD 1.2 peer is answered with
 * nothing, which leaves the peer's schema as it was, and a schema change it pushes is ignored; both are counted.
 * <p>
 * HCD 1.2 does not pull the schema of a peer of another major version by itself, and the harness runs without gossip, so
 * the test makes the HCD 1.2 node do what DSE does. What the mode does with the system keyspaces of DSE is
 * {@link Dse6ModeToMetadataServiceTest}'s.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6SystemKeyspacesTest extends DseDialectTestBase
{
    private static final int HCD = 2;
    /** The keyspace the HCD 1.2 node pushes to the upgraded node. */
    private static final String PUSHED_KEYSPACE = "pushed_by_hcd12";

    @Test
    public void noSchemaCrossesBetweenAnUpgradedNodeAndAnOldOne() throws Throwable
    {
        dse6TestCase(2)
        .nodesToUpgrade(1)
        .setup(cluster -> cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY)"))
        .runAfterNodeUpgrade((cluster, node) -> {
            // the HCD 1.2 node pulls the upgraded node's schema at the DSE dialect, as DSE does, and merges the answer
            UUID before = hcdSchemaVersion(cluster.get(HCD));
            assertThat(hcdPullsAndMergesSchemaOf(cluster.get(node).broadcastAddress())).isZero();
            assertThat(hcdSchemaVersion(cluster.get(HCD))).isEqualTo(before);
            assertThat(compatStatus(cluster, node)).contains(SchemaPullVerbHandler.SCHEMA_PULL_WITHOUT_SCHEMA);

            hcdPushesKeyspaceTo(cluster.get(node).broadcastAddress());
            awaitAsserted(() -> assertThat(compatStatus(cluster, node)).contains(GossipSchemaCoordinator.SCHEMA_PUSH_IGNORED));
            assertThat(cluster.get(node).executeInternal("SELECT keyspace_name FROM system_schema.keyspaces " +
                                                         "WHERE keyspace_name = ?", PUSHED_KEYSPACE))
            .as("the keyspace pushed by the HCD 1.2 node").isEmpty();
        })
        .run();
    }

    /**
     * Runs inside the HCD 1.2 node, by reflection: sends the upgraded node, at the DSE dialect, the schema push of a
     * new keyspace, as a DSE node pushes a DDL to a peer it considers schema-compatible.
     */
    private static void hcdPushesKeyspaceTo(InetSocketAddress upgraded) throws Exception
    {
        ClassLoader classLoader = instanceClassLoader(HCD);
        Class<?> addressClass = Class.forName("org.apache.cassandra.locator.InetAddressAndPort", true, classLoader);
        Object address = addressClass.getMethod("getByAddressOverrideDefaults", InetAddress.class, Integer.class)
                                     .invoke(null, upgraded.getAddress(), upgraded.getPort());
        Class<?> paramsClass = Class.forName("org.apache.cassandra.schema.KeyspaceParams", true, classLoader);
        Class<?> keyspaceClass = Class.forName("org.apache.cassandra.schema.KeyspaceMetadata", true, classLoader);
        Object keyspace = keyspaceClass.getMethod("create", String.class, paramsClass)
                                       .invoke(null, PUSHED_KEYSPACE,
                                               paramsClass.getMethod("simple", int.class).invoke(null, 1));
        Method makeCreate = Class.forName("org.apache.cassandra.schema.SchemaKeyspace", true, classLoader)
                                 .getDeclaredMethod("makeCreateKeyspaceMutation", keyspaceClass, long.class);
        makeCreate.setAccessible(true);
        long timestamp = (long) Class.forName("org.apache.cassandra.utils.FBUtilities", true, classLoader)
                                     .getMethod("timestampMicros").invoke(null);
        Object builder = makeCreate.invoke(null, keyspace, timestamp);
        Object mutation = Class.forName("org.apache.cassandra.db.Mutation$SimpleBuilder", true, classLoader)
                               .getMethod("build").invoke(builder);

        Class<?> verbClass = Class.forName("org.apache.cassandra.net.Verb", true, classLoader);
        Class<?> messageClass = Class.forName("org.apache.cassandra.net.Message", true, classLoader);
        Object push = messageClass.getMethod("out", verbClass, Object.class)
                                  .invoke(null, verbClass.getField("SCHEMA_PUSH_REQ").get(null),
                                          Collections.singletonList(mutation));
        Object messaging = Class.forName("org.apache.cassandra.net.MessagingService", true, classLoader)
                                .getMethod("instance").invoke(null);
        messaging.getClass().getMethod("send", messageClass, addressClass).invoke(messaging, push, address);
    }

    /**
     * Runs inside the HCD 1.2 node, by reflection (test classes are not shared with the instances of this harness):
     * sends a schema pull to the upgraded node, waits for the answer and merges it as the HCD 1.2 migration coordinator
     * merges the answer to its own pulls. Returns the number of schema mutations the answer carried.
     */
    private static int hcdPullsAndMergesSchemaOf(InetSocketAddress upgraded) throws Exception
    {
        ClassLoader classLoader = instanceClassLoader(HCD);
        Class<?> addressClass = Class.forName("org.apache.cassandra.locator.InetAddressAndPort", true, classLoader);
        Object address = addressClass.getMethod("getByAddressOverrideDefaults", InetAddress.class, Integer.class)
                                     .invoke(null, upgraded.getAddress(), upgraded.getPort());
        Class<?> verbClass = Class.forName("org.apache.cassandra.net.Verb", true, classLoader);
        Class<?> messageClass = Class.forName("org.apache.cassandra.net.Message", true, classLoader);
        Object request = messageClass.getMethod("out", verbClass, Object.class)
                                     .invoke(null, verbClass.getField("SCHEMA_PULL_REQ").get(null),
                                             Class.forName("org.apache.cassandra.net.NoPayload", true, classLoader)
                                                  .getField("noPayload").get(null));

        CompletableFuture<Collection<?>> answer = new CompletableFuture<>();
        Class<?> callbackClass = Class.forName("org.apache.cassandra.net.RequestCallback", true, classLoader);
        InvocationHandler handler = (proxy, method, args) -> {
            switch (method.getName())
            {
                case "onResponse":
                    answer.complete((Collection<?>) messageClass.getField("payload").get(args[0]));
                    return null;
                case "onFailure":
                    answer.completeExceptionally(new AssertionError("the schema pull failed: " + args[1]));
                    return null;
                case "invokeOnFailure":
                    return true;
                case "toString":
                    return "schema pull callback";
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "equals":
                    return proxy == args[0];
                // the other default methods of HCD 1.2's RequestCallback, answered as their defaults do
                case "trackLatencyForSnitch":
                    return false;
                case "getRequestSensors":
                    return null;
                default:
                    throw new AssertionError("unexpected call to the schema pull callback: " + method);
            }
        };
        Object callback = Proxy.newProxyInstance(classLoader, new Class<?>[]{ callbackClass }, handler);
        Object messaging = Class.forName("org.apache.cassandra.net.MessagingService", true, classLoader)
                                .getMethod("instance").invoke(null);
        messaging.getClass().getMethod("sendWithCallback", messageClass, addressClass, callbackClass)
                 .invoke(messaging, request, address, callback);
        Collection<?> mutations = answer.get(30, TimeUnit.SECONDS);

        Class<?> schemaClass = Class.forName("org.apache.cassandra.schema.Schema", true, classLoader);
        Object updateHandler = schemaClass.getField("updateHandler").get(schemaClass.getField("instance").get(null));
        Method merge = updateHandler.getClass().getDeclaredMethod("applyMutationsFromCoordinator", addressClass,
                                                                  Collection.class);
        merge.setAccessible(true);
        merge.invoke(updateHandler, address, mutations);
        return mutations.size();
    }

    /** The schema version of an HCD 1.2 node, from its {@code system.local} table. */
    private static UUID hcdSchemaVersion(IInstance instance)
    {
        return (UUID) instance.executeInternal("SELECT schema_version FROM system.local")[0][0];
    }
}
