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
package org.apache.cassandra.schema;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.base.Objects;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.accord.topology.FastPathStrategy;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.serialization.MetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY;
import static org.apache.cassandra.tcm.serialization.Version.MIN_ACCORD_VERSION;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * An immutable class representing keyspace parameters (durability and replication).
 */
public final class KeyspaceParams
{
    public static final Serializer serializer = new Serializer();

    private static final Logger logger = LoggerFactory.getLogger(KeyspaceParams.class);

    public static final boolean DEFAULT_DURABLE_WRITES = true;
    private static final String EMPTY_COMMENT = "";
    private static final String EMPTY_SECURITY_LABEL = "";

    /**
     * This determines durable writes for the {@link org.apache.cassandra.schema.SchemaConstants#SCHEMA_KEYSPACE_NAME}
     * and {@link org.apache.cassandra.schema.SchemaConstants#SYSTEM_KEYSPACE_NAME} keyspaces,
     * the only reason it is not final is for commitlog unit tests. It should only be changed for testing purposes.
     */
    @VisibleForTesting
    public static boolean DEFAULT_LOCAL_DURABLE_WRITES = true;

    public enum Option
    {
        DURABLE_WRITES,
        REPLICATION,
        FAST_PATH;

        @Override
        public String toString()
        {
            return toLowerCaseLocalized(name());
        }
    }

    public final boolean durableWrites;
    public final ReplicationParams replication;
    public final FastPathStrategy fastPath;
    public final String comment;
    public final String securityLabel;

    public KeyspaceParams(boolean durableWrites, ReplicationParams replication, FastPathStrategy fastPath)
    {
        this(durableWrites, replication, fastPath, EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    private static final Map<String, String> SYSTEM_DISTRIBUTED_NTS_OVERRIDE = getSystemDistributedNtsOverride();

    public KeyspaceParams(boolean durableWrites, ReplicationParams replication, FastPathStrategy fastPath, String comment, String securityLabel)
    {
        this.durableWrites = durableWrites;
        this.replication = replication;
        this.fastPath = fastPath;
        this.comment = comment == null ? EMPTY_COMMENT : comment;
        this.securityLabel = securityLabel == null ? EMPTY_SECURITY_LABEL : securityLabel;
    }

    public static KeyspaceParams create(boolean durableWrites, Map<String, String> replication, FastPathStrategy fastPath)
    {
        return new KeyspaceParams(durableWrites, ReplicationParams.fromMap(replication), fastPath, EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams create(boolean durableWrites, Map<String, String> replication, Map<String, String> fastPath)
    {
        return create(durableWrites, replication, FastPathStrategy.fromMap(fastPath));
    }

    public static KeyspaceParams create(boolean durableWrites, Map<String, String> replication)
    {
        return create(durableWrites, replication, FastPathStrategy.simple());
    }

    public static KeyspaceParams local()
    {
        return new KeyspaceParams(DEFAULT_LOCAL_DURABLE_WRITES, ReplicationParams.local(), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams simple(int replicationFactor)
    {
        return new KeyspaceParams(true, ReplicationParams.simple(replicationFactor), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams simple(String replicationFactor)
    {
        return new KeyspaceParams(true, ReplicationParams.simple(replicationFactor), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams simpleTransient(int replicationFactor)
    {
        return new KeyspaceParams(false, ReplicationParams.simple(replicationFactor), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams everywhere()
    {
        return new KeyspaceParams(true, ReplicationParams.everywhere(), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public static KeyspaceParams nts(Object... args)
    {
        return new KeyspaceParams(true, ReplicationParams.nts(args), FastPathStrategy.simple(), EMPTY_COMMENT, EMPTY_SECURITY_LABEL);
    }

    public KeyspaceParams withSwapped(ReplicationParams params)
    {
        return new KeyspaceParams(durableWrites, params, fastPath, comment, securityLabel);
    }

    public KeyspaceParams withComment(String comment)
    {
        return new KeyspaceParams(durableWrites, replication, fastPath, comment, securityLabel);
    }

    public KeyspaceParams withSecurityLabel(String securityLabel)
    {
        return new KeyspaceParams(durableWrites, replication, fastPath, comment, securityLabel);
    }

    public void validate(String name, ClientState state, ClusterMetadata metadata)
    {
        replication.validate(name, state, metadata);
    }

    /**
     * Used to pick the default replication strategy for all distributed system keyspaces.
     * The default will be SimpleStrategy and a hard coded RF factor.
     * <p>
     * One can change this default to NTS by passing in system properties:
     * -Dcassandra.system_distributed_replication_per_dc=3
     * -Dcassandra.system_distributed_replication_dc_names=cloud-east,cloud-west
     */
    public static KeyspaceParams systemDistributed(int rf)
    {
        if (!SYSTEM_DISTRIBUTED_NTS_OVERRIDE.isEmpty())
        {
            logger.info("Using override for distributed system keyspaces: {}", SYSTEM_DISTRIBUTED_NTS_OVERRIDE);
            return create(true, SYSTEM_DISTRIBUTED_NTS_OVERRIDE);
        }

        return simple(rf);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof KeyspaceParams))
            return false;

        KeyspaceParams p = (KeyspaceParams) o;

        return durableWrites == p.durableWrites
               && replication.equals(p.replication)
               && fastPath.equals(p.fastPath)
               && comment.equals(p.comment)
               && securityLabel.equals(p.securityLabel);
    }

    @Override
    public int hashCode()
    {
        return Objects.hashCode(durableWrites, replication, fastPath, comment, securityLabel);
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add(Option.DURABLE_WRITES.toString(), durableWrites)
                          .add(Option.REPLICATION.toString(), replication)
                          .add(Option.FAST_PATH.toString(), fastPath.toString())
                          .add("COMMENT", comment)
                          .add("SECURITY_LABEL", securityLabel)
                          .toString();
    }

    public static class Serializer implements MetadataSerializer<KeyspaceParams>
    {
        public void serialize(KeyspaceParams t, DataOutputPlus out, Version version) throws IOException
        {
            ReplicationParams.serializer.serialize(t.replication, out, version);
            out.writeBoolean(t.durableWrites);
            if (version.isAtLeast(MIN_ACCORD_VERSION))
                FastPathStrategy.serializer.serialize(t.fastPath, out, version);
            if (version.isAtLeast(Version.V8))
            {
                out.writeUTF(t.comment);
                out.writeUTF(t.securityLabel);
            }
        }

        public KeyspaceParams deserialize(DataInputPlus in, Version version) throws IOException
        {
            ReplicationParams params = ReplicationParams.serializer.deserialize(in, version);
            boolean durableWrites = in.readBoolean();
            FastPathStrategy fastPath = version.isAtLeast(MIN_ACCORD_VERSION)
                    ? FastPathStrategy.serializer.deserialize(in, version)
                    : FastPathStrategy.simple();
            String comment = EMPTY_COMMENT;
            String securityLabel = EMPTY_SECURITY_LABEL;
            if (version.isAtLeast(Version.V8))
            {
                comment = in.readUTF();
                securityLabel = in.readUTF();
            }
            return new KeyspaceParams(durableWrites, params, fastPath, comment, securityLabel);
        }

        public long serializedSize(KeyspaceParams t, Version version)
        {
            return ReplicationParams.serializer.serializedSize(t.replication, version) +
                   TypeSizes.sizeof(t.durableWrites) +
                   (version.isAtLeast(Version.V8) ? TypeSizes.sizeof(t.comment) : 0) +
                   (version.isAtLeast(Version.V8) ? TypeSizes.sizeof(t.securityLabel) : 0) +
                   (version.isAtLeast(MIN_ACCORD_VERSION) ? FastPathStrategy.serializer.serializedSize(t.fastPath, version) : 0);
        }
    }

    @VisibleForTesting
    static Map<String, String> getSystemDistributedNtsOverride()
    {
        int rfOverride = -1;
        List<String> dcOverride = Collections.emptyList();
        ImmutableMap.Builder<String, String> ntsOverride = ImmutableMap.builder();

        try
        {
            rfOverride = SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.getInt(-1);
            dcOverride = Splitter.on(',').trimResults().omitEmptyStrings().splitToList(SYSTEM_DISTRIBUTED_NTS_DC_OVERRIDE_PROPERTY.getString(","));
        }
        catch (RuntimeException ex)
        {
            logger.error("Error parsing system distributed replication override properties", ex);
        }

        if (rfOverride != -1 && !dcOverride.isEmpty())
        {
            // Validate reasonable defaults
            if (rfOverride <= 0 || rfOverride > 5)
            {
                logger.error("Invalid value for {}", SYSTEM_DISTRIBUTED_NTS_RF_OVERRIDE_PROPERTY.getKey());
            }
            else
            {
                for (String dc : dcOverride)
                    ntsOverride.put(dc, String.valueOf(rfOverride));

                ntsOverride.put(ReplicationParams.CLASS, NetworkTopologyStrategy.class.getCanonicalName());
                return ntsOverride.build();
            }
        }

        return Collections.emptyMap();
    }
}
