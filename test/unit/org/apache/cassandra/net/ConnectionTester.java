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

package org.apache.cassandra.net;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.Builder;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.transport.TlsTestUtils;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.NOT_REQUIRED;
import static org.apache.cassandra.net.ConnectionType.LARGE_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_10;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_12;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.MessagingService.minimum_version;
import static org.apache.cassandra.net.OutboundConnectionSettings.Framing.LZ4;

/**
 * The connection settings and set-up of the tests of {@link OutboundConnection} and {@link InboundSockets}.
 */
abstract class ConnectionTester
{
    protected static final Logger logger = LoggerFactory.getLogger(ConnectionTester.class);
    protected static final SocketFactory factory = new SocketFactory();

    private final Map<Verb, Supplier<? extends IVersionedAsymmetricSerializer<?, ?>>> serializers = new HashMap<>();
    private final Map<Verb, Supplier<? extends IVerbHandler<?>>> handlers = new HashMap<>();
    private final Map<Verb, ToLongFunction<TimeUnit>> timeouts = new HashMap<>();

    protected void unsafeSetSerializer(Verb verb, Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> supplier) throws Throwable
    {
        serializers.putIfAbsent(verb, verb.unsafeSetSerializer(supplier));
    }

    protected void unsafeSetHandler(Verb verb, Supplier<? extends IVerbHandler<?>> supplier) throws Throwable
    {
        handlers.putIfAbsent(verb, verb.unsafeSetHandler(supplier));
    }

    @After
    public void resetVerbs() throws Throwable
    {
        for (Map.Entry<Verb, Supplier<? extends IVersionedAsymmetricSerializer<?, ?>>> e : serializers.entrySet())
            e.getKey().unsafeSetSerializer(e.getValue());
        serializers.clear();
        for (Map.Entry<Verb, Supplier<? extends IVerbHandler<?>>> e : handlers.entrySet())
            e.getKey().unsafeSetHandler(e.getValue());
        handlers.clear();
        for (Map.Entry<Verb, ToLongFunction<TimeUnit>> e : timeouts.entrySet())
            e.getKey().unsafeSetExpiration(e.getValue());
        timeouts.clear();
    }

    private static volatile long originalReadRpcTimeout = 0;

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
        ClusterMetadataTestHelper.register(FBUtilities.getBroadcastAddressAndPort());
        CommitLog.instance.start();
        // reconnect attempts wait getMinRpcTimeout() / 2, and some tests wait for them once per setting
        originalReadRpcTimeout = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setReadRpcTimeout(200L);
    }

    @AfterClass
    public static void cleanup() throws InterruptedException
    {
        factory.shutdownNow();
        DatabaseDescriptor.setReadRpcTimeout(originalReadRpcTimeout);
    }

    interface SendTest
    {
        void accept(InboundMessageHandlers inbound, OutboundConnection outbound, InetAddressAndPort endpoint) throws Throwable;
    }

    interface ManualSendTest
    {
        void accept(Settings settings, InboundSockets inbound, OutboundConnection outbound, InetAddressAndPort endpoint) throws Throwable;
    }

    static class Settings
    {
        static final Settings SMALL = new Settings(SMALL_MESSAGES);
        static final Settings LARGE = new Settings(LARGE_MESSAGES);
        final ConnectionType type;
        final Function<OutboundConnectionSettings, OutboundConnectionSettings> outbound;
        final Function<InboundConnectionSettings, InboundConnectionSettings> inbound;
        Settings(ConnectionType type)
        {
            this(type, Function.identity(), Function.identity());
        }
        Settings(ConnectionType type, Function<OutboundConnectionSettings, OutboundConnectionSettings> outbound,
                 Function<InboundConnectionSettings, InboundConnectionSettings> inbound)
        {
            this.type = type;
            this.outbound = outbound;
            this.inbound = inbound;
        }
        Settings outbound(Function<OutboundConnectionSettings, OutboundConnectionSettings> outbound)
        {
            return new Settings(type, this.outbound.andThen(outbound), inbound);
        }
        Settings inbound(Function<InboundConnectionSettings, InboundConnectionSettings> inbound)
        {
            return new Settings(type, outbound, this.inbound.andThen(inbound));
        }
        Settings override(Settings settings)
        {
            return new Settings(settings.type != null ? settings.type : type,
                                outbound.andThen(settings.outbound),
                                inbound.andThen(settings.inbound));
        }
    }

    static final EncryptionOptions.Builder<EncryptionOptions.ServerEncryptionOptions> encryptionOptionsBuilder =
            new Builder()
            .withLegacySslStoragePort(true)
            .withInternodeEncryption(EncryptionOptions.ServerEncryptionOptions.InternodeEncryption.all)
            .withOptional(true)
            .withKeyStore(TlsTestUtils.SERVER_KEYSTORE_PATH)
            .withKeyStorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
            .withTrustStore(TlsTestUtils.SERVER_TRUSTSTORE_PATH)
            .withTrustStorePassword(TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD)
            .withRequireClientAuth(NOT_REQUIRED)
            .withCipherSuites("TLS_RSA_WITH_AES_128_CBC_SHA");
    static final EncryptionOptions.ServerEncryptionOptions encryptionOptions = encryptionOptionsBuilder.build();

    // 30 is not supported in 5.0
    // 40 is used for CNDB compatibility
    static final AcceptVersions legacy = new AcceptVersions(VERSION_40, VERSION_40);
    static final AcceptVersions ds10 = new AcceptVersions(minimum_version, VERSION_DS_10);
    static final AcceptVersions ds11 = new AcceptVersions(minimum_version, VERSION_DS_11);
    static final AcceptVersions ds12 = new AcceptVersions(minimum_version, VERSION_DS_12);
    static final AcceptVersions current = new AcceptVersions(current_version, current_version);

    static final List<Function<Settings, Settings>> MESSAGGING_VERSIONS = ImmutableList.of(
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(legacy))
                            .inbound(inbound -> inbound.withAcceptMessaging(legacy)),
        // Mismatched versions (in both directions) to ensure both peers will still agree on the same version.
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds11))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds10)),
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds10))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds11)),
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds12))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds11)),
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds11))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds12)),
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds12))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds10)),
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(ds10))
                            .inbound(inbound -> inbound.withAcceptMessaging(ds12)),
        // This setting ensures that we cover the current case for the power set where no versions are overridden.
        settings -> settings.outbound(outbound -> outbound.withAcceptVersions(current))
                            .inbound(inbound -> inbound.withAcceptMessaging(current))
    );


    static final List<Function<Settings, Settings>> MODIFIERS = ImmutableList.of(
        settings -> settings.outbound(outbound -> outbound.withEncryption(encryptionOptions))
                            .inbound(inbound -> inbound.withEncryption(encryptionOptions)),
        settings -> settings.outbound(outbound -> outbound.withFraming(LZ4))
    );

    // Messaging versions are a kind of modifier, but they can only be applied once per setting, so they are broken
    // out into a separate list.
    static final List<Settings> SETTINGS = applyPowerSet(
        ImmutableList.of(Settings.SMALL, Settings.LARGE),
        MESSAGGING_VERSIONS,
        MODIFIERS
    );

    private static List<Settings> applyPowerSet(List<Settings> settings,
                                                List<Function<Settings, Settings>> messagingVersions,
                                                List<Function<Settings, Settings>> modifiers)
    {
        List<Settings> result = new ArrayList<>();
        for (Function<Settings, Settings> messagingVersion : messagingVersions)
        {
            for (Set<Function<Settings, Settings>> set : Sets.powerSet(new HashSet<>(modifiers)))
            {
                for (Settings s : settings)
                {
                    for (Function<Settings, Settings> f : set)
                        s = f.apply(s);
                    s = messagingVersion.apply(s);
                    result.add(s);
                }
            }
        }
        return result;
    }

    protected void test(Settings extraSettings, SendTest test) throws Throwable
    {
        for (Settings s : SETTINGS)
            doTest(s.override(extraSettings), test);
    }
    protected void test(SendTest test) throws Throwable
    {
        for (Settings s : SETTINGS)
            doTest(s, test);
    }

    protected void testManual(ManualSendTest test) throws Throwable
    {
        for (Settings s : SETTINGS)
            doTestManual(s, test);
    }

    protected void doTest(Settings settings, SendTest test) throws Throwable
    {
        doTestManual(settings, (ignore, inbound, outbound, endpoint) -> {
            inbound.open().sync();
            test.accept(MessagingService.instance().getInbound(endpoint), outbound, endpoint);
        });
    }

    protected void doTestManual(Settings settings, ManualSendTest test) throws Throwable
    {
        InetAddressAndPort endpoint = FBUtilities.getBroadcastAddressAndPort();
        InboundConnectionSettings inboundSettings = settings.inbound.apply(new InboundConnectionSettings())
                                                                    .withBindAddress(endpoint)
                                                                    .withSocketFactory(factory);
        InboundSockets inbound = new InboundSockets(Collections.singletonList(inboundSettings));
        OutboundConnectionSettings outboundTemplate = settings.outbound.apply(new OutboundConnectionSettings(endpoint))
                                                                       .withDefaultReserveLimits()
                                                                       .withSocketFactory(factory)
                                                                       .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.EndpointAndGlobal reserveCapacityInBytes = new ResourceLimits.EndpointAndGlobal(new ResourceLimits.Concurrent(outboundTemplate.applicationSendQueueReserveEndpointCapacityInBytes), outboundTemplate.applicationSendQueueReserveGlobalCapacityInBytes);
        OutboundConnection outbound = new OutboundConnection(settings.type, outboundTemplate, reserveCapacityInBytes);
        try
        {
            logger.info("Running {} {} -> {}", outbound.messagingVersion(), outbound.settings(), inboundSettings);
            test.accept(settings, inbound, outbound, endpoint);
        }
        finally
        {
            outbound.close(false);
            inbound.close().get(30L, SECONDS);
            outbound.close(false).get(30L, SECONDS);
            resetVerbs();
            MessagingService.instance().messageHandlers.clear();
        }
    }
}
