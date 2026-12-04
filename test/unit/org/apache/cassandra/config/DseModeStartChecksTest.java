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

package org.apache.cassandra.config;

import java.util.HashMap;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.auth.AllowAllCIDRAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.auth.CassandraCIDRAuthorizer;
import org.apache.cassandra.auth.CassandraNetworkAuthorizer;
import org.apache.cassandra.auth.IAuthenticator;
import org.apache.cassandra.auth.MutualTlsAuthenticator;
import org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOREPAIR_ENABLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node on the DSE upgrade path doesn't start with a materialized view, a network or CIDR authorizer, a mutual TLS
 * authenticator, or ignoring index classes it doesn't have.
 */
public class DseModeStartChecksTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        // building and dropping a view record it there
        StorageService.instance.setUpDistributedSystemKeyspaces();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());
        DatabaseDescriptor.setCIDRAuthorizer(new AllowAllCIDRAuthorizer());
    }

    @Test
    public void testView()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        String view = createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL PRIMARY KEY (v, pk, ck)");
        assertStartRefused("materialized view " + KEYSPACE + '.' + view);
    }

    @Test
    public void testAuthorizers()
    {
        DatabaseDescriptor.setNetworkAuthorizer(new CassandraNetworkAuthorizer());
        assertStartRefused("network_authorizer " + CassandraNetworkAuthorizer.class.getName());
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());

        DatabaseDescriptor.setCIDRAuthorizer(new CassandraCIDRAuthorizer(null));
        assertStartRefused("cidr_authorizer " + CassandraCIDRAuthorizer.class.getName());
        DatabaseDescriptor.setCIDRAuthorizer(new AllowAllCIDRAuthorizer());

        IAuthenticator authenticator = DatabaseDescriptor.getAuthenticator();
        try
        {
            DatabaseDescriptor.setAuthenticator(Mockito.mock(MutualTlsAuthenticator.class));
            assertStartRefused("authenticator " + MutualTlsAuthenticator.class.getName());
            DatabaseDescriptor.setAuthenticator(Mockito.mock(MutualTlsWithPasswordFallbackAuthenticator.class));
            assertStartRefused("authenticator " + MutualTlsWithPasswordFallbackAuthenticator.class.getName());
        }
        finally
        {
            DatabaseDescriptor.setAuthenticator(authenticator);
        }
    }

    @Test
    public void testUnknownIndexClasses()
    {
        try (WithProperties properties = new WithProperties().set(INDEX_UNKNOWN_IGNORE, true))
        {
            assertStartRefused("-Dcassandra.index.unknown_custom_class.ignore=true");
        }
    }

    @Test
    public void testAutoRepair()
    {
        try (WithProperties properties = new WithProperties().set(AUTOREPAIR_ENABLE, true))
        {
            DatabaseDescriptor.getAutoRepairConfig().setAutoRepairSchedulingEnabled(true);
            assertStartRefused("auto_repair.enabled: true");
        }
        finally
        {
            DatabaseDescriptor.getAutoRepairConfig().setAutoRepairSchedulingEnabled(false);
        }
    }

    private static void assertStartRefused(String refusal)
    {
        start(StorageCompatibilityMode.NONE);
        assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();

        start(StorageCompatibilityMode.DSE_6_8);
        assertThatThrownBy(DseModeChecks::validateStart).isInstanceOf(ConfigurationException.class)
                                                        .hasMessageStartingWith("storage_compatibility_mode DSE_6_8 doesn't start with ")
                                                        .hasMessageContaining(refusal);
        start(StorageCompatibilityMode.UPGRADING);
        assertThatThrownBy(DseModeChecks::validateStart).isInstanceOf(ConfigurationException.class)
                                                        .hasMessageStartingWith("storage_compatibility_mode UPGRADING after DSE_6_8 doesn't start with ")
                                                        .hasMessageContaining(refusal);

        start(StorageCompatibilityMode.HCD_1);
        start(StorageCompatibilityMode.UPGRADING);
        assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
