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
package org.apache.cassandra.cql3.statements.schema;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.RawKeyspaceAwareStatement;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.ReplicationFactor;
import org.apache.cassandra.locator.SimpleStrategy;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata.KeyspaceDiff;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.accord.topology.AccordDecommission;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.transport.Event.SchemaChange;
import org.apache.cassandra.transport.Event.SchemaChange.Change;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT;
import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNSAFE_TRANSIENT_CHANGES;

public final class AlterKeyspaceStatement extends AlterSchemaStatement implements AlterSchemaStatement.WithKeyspaceAttributes
{
    private static final Logger logger = LoggerFactory.getLogger(AlterKeyspaceStatement.class);

    private static final boolean allow_alter_rf_during_range_movement = ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT.getBoolean();
    private static final boolean allow_unsafe_transient_changes = ALLOW_UNSAFE_TRANSIENT_CHANGES.getBoolean();

    private final KeyspaceAttributes attrs;
    private final boolean ifExists;
    private boolean hasIgnoredOptions;

    public AlterKeyspaceStatement(String queryString, String keyspaceName, KeyspaceAttributes attrs, boolean ifExists)
    {
        super(queryString, keyspaceName);
        this.attrs = attrs;
        this.ifExists = ifExists;
    }

    public Object getAttribute(String key)
    {
        return attrs.getProperty(key);
    }

    public void overrideAttribute(String oldKey, String newKey, String newValue)
    {
        attrs.removeProperty(oldKey);
        attrs.addProperty(newKey, newValue);
    }

    public void overrideAttribute(String oldKey, String newKey, Map<String, String> newValue)
    {
        attrs.removeProperty(oldKey);
        attrs.addProperty(newKey, newValue);
    }

    @Override
    public boolean compatibleWith(ClusterMetadata metadata)
    {
        return metadata.directory.commonSerializationVersion.isAtLeast(Version.V0);
    }

    public Keyspaces apply(ClusterMetadata metadata)
    {
        attrs.validate();

        Keyspaces schema = metadata.schema.getKeyspaces();
        KeyspaceMetadata keyspace = schema.getNullable(keyspaceName);
        if (null == keyspace)
        {
            if (!ifExists)
                throw ire("Keyspace '%s' doesn't exist", keyspaceName);
            return schema;
        }

        KeyspaceMetadata newKeyspace = keyspace.withSwapped(attrs.asAlteredKeyspaceParams(keyspace.params));

        if (attrs.getReplicationStrategyClass() != null && attrs.getReplicationStrategyClass().equals(SimpleStrategy.class.getSimpleName()))
            Guardrails.simpleStrategyEnabled.ensureEnabled(state);

        // a committed ALTER is replayed without a client state and must apply as it did when committed
        if (state != null && newKeyspace.params.replication.isMeta() && !keyspace.name.equals(SchemaConstants.METADATA_KEYSPACE_NAME))
            throw ire("Can not alter a keyspace to use MetaReplicationStrategy");

        if (newKeyspace.params.replication.klass.equals(LocalStrategy.class))
            throw ire("Unable to use given strategy class: LocalStrategy is reserved for internal use.");

        newKeyspace.validate(metadata, state, keyspace);
        newKeyspace.replicationStrategy.validate(metadata);

        validateNoRangeMovements();
        validateTransientReplication(keyspace, newKeyspace);

        // Because we used to not properly validate unrecognized options, we only log a warning if we find one.
        try
        {
            newKeyspace.replicationStrategy.validateExpectedOptions(metadata);
        }
        catch (ConfigurationException e)
        {
            logger.warn("Ignoring {}", e.getMessage());
        }

        return schema.withAddedOrUpdated(newKeyspace);
    }

    @Override
    protected Pair<ClusterMetadata, KeyspacesDiff> commit(ClusterMetadata metadata)
    {
        if (!allow_alter_rf_during_range_movement && attrs.hasOption(KeyspaceParams.Option.REPLICATION))
            AccordDecommission.prepareToAlterReplication(keyspaceName, this);
        return super.commit(metadata);
    }

    SchemaChange schemaChangeEvent(KeyspacesDiff diff)
    {
        return new SchemaChange(Change.UPDATED, keyspaceName);
    }

    public void authorize(ClientState client)
    {
        client.ensureKeyspacePermission(keyspaceName, Permission.ALTER);
    }

    @Override
    public void validate(ClientState state)
    {
        super.validate(state);

        Guardrails.keyspaceProperties.guard(attrs.updatedProperties(), property -> {
            attrs.removeProperty(property);
            hasIgnoredOptions = true;
        }, state);

        validateFullReplicas(ClusterMetadata.current());
    }

    /**
     * Refuses changes that could make a transient replica a full one. That transition lacks the pending state necessary
     * for correctness, so the replica would be read as if it had all data. This is only for new statements, as older
     * ones in the metadata log have to be applied.
     */
    private void validateFullReplicas(ClusterMetadata metadata)
    {
        KeyspaceMetadata current = metadata.schema.getKeyspaces().getNullable(keyspaceName);
        if (allow_unsafe_transient_changes || current == null || !current.replicationStrategy.hasTransientReplicas())
            return;

        attrs.validate();
        KeyspaceMetadata proposed = current.withSwapped(attrs.asAlteredKeyspaceParams(current.params));
        if (changesFullReplicasWithTransient(current.replicationStrategy, proposed.replicationStrategy))
            throw new ConfigurationException("Can't add or remove full replicas if there are any transient replicas. You must first remove all transient replicas, then change the # of full replicas, then add back the transient replicas");
    }

    private static boolean changesFullReplicasWithTransient(AbstractReplicationStrategy oldStrategy, AbstractReplicationStrategy newStrategy)
    {
        if (!(oldStrategy instanceof NetworkTopologyStrategy && newStrategy instanceof NetworkTopologyStrategy))
            return changesFullReplicasWithTransient(oldStrategy.getReplicationFactor(), newStrategy.getReplicationFactor());

        NetworkTopologyStrategy oldNts = (NetworkTopologyStrategy) oldStrategy;
        NetworkTopologyStrategy newNts = (NetworkTopologyStrategy) newStrategy;
        for (String dc : oldNts.getDatacenters())
        {
            if (changesFullReplicasWithTransient(oldNts.getReplicationFactor(dc), newNts.getReplicationFactor(dc)))
                return true;
        }
        return false;
    }

    private static boolean changesFullReplicasWithTransient(ReplicationFactor oldRF, ReplicationFactor newRF)
    {
        if (!oldRF.hasTransientReplicas() || newRF.fullReplicas == oldRF.fullReplicas)
            return false;

        // The same replicas can have fewer full ones. If their number changes too, the racks can turn a transient
        // replica into a full one.
        return newRF.fullReplicas > oldRF.fullReplicas || newRF.allReplicas != oldRF.allReplicas;
    }

    /**
     * The statement is replayed from the metadata log as this text, so it is written without the options the
     * guardrails ignored.
     */
    @Override
    public String cql()
    {
        String options = hasIgnoredOptions || attrs.hasObsoleteOptions() ? attrs.toCql() : null;
        if (options == null || options.isEmpty())
            return super.cql();
        return String.format("ALTER KEYSPACE %s%s WITH %s",
                             ifExists ? "IF EXISTS " : "",
                             ColumnIdentifier.maybeQuote(keyspaceName),
                             options);
    }

    @Override
    Set<String> clientWarnings(KeyspacesDiff diff)
    {
        HashSet<String> clientWarnings = new HashSet<>();
        if (diff.isEmpty())
            return clientWarnings;

        KeyspaceDiff keyspaceDiff = diff.altered.get(0);

        AbstractReplicationStrategy before = keyspaceDiff.before.replicationStrategy;
        AbstractReplicationStrategy after = keyspaceDiff.after.replicationStrategy;

        if (before.getReplicationFactor().fullReplicas < after.getReplicationFactor().fullReplicas)
            clientWarnings.add("When increasing replication factor you need to run a full (-full) repair to distribute the data.");

        return clientWarnings;
    }

    private void validateNoRangeMovements()
    {
        if (allow_alter_rf_during_range_movement)
            return;

        ClusterMetadata metadata = ClusterMetadata.current();
        NodeId nodeId = metadata.directory.peerId(FBUtilities.getBroadcastAddressAndPort());
        Set<InetAddressAndPort> notNormalEndpoints = metadata.directory.states.entrySet().stream().filter(e -> !e.getKey().equals(nodeId)).filter(e -> {
            switch (e.getValue())
            {
                case BOOTSTRAPPING:
                case LEAVING:
                case MOVING:
                    return true;
                default:
                    return false;
            }

        }).map(e -> metadata.directory.endpoint(e.getKey())).collect(Collectors.toSet());

        if (!notNormalEndpoints.isEmpty())
        {
            throw new ConfigurationException("Cannot alter RF while some endpoints are not in normal state (no range movements): " + notNormalEndpoints);
        }
    }

    private void validateTransientReplication(KeyspaceMetadata current, KeyspaceMetadata proposed)
    {
        //If there is no read traffic there are some extra alterations you can safely make, but this is so atypical
        //that a good default is to not allow unsafe changes
        if (allow_unsafe_transient_changes)
            return;

        ReplicationFactor oldRF = current.replicationStrategy.getReplicationFactor();
        ReplicationFactor newRF = proposed.replicationStrategy.getReplicationFactor();

        int oldTrans = oldRF.transientReplicas();
        int oldFull = oldRF.fullReplicas;
        int newTrans = newRF.transientReplicas();
        int newFull = newRF.fullReplicas;

        if (newTrans > 0)
        {
            if (DatabaseDescriptor.getNumTokens() > 1)
                throw new ConfigurationException(String.format("Transient replication is not supported with vnodes yet"));


            if (!current.views.isEmpty())
                throw new ConfigurationException("Cannot use transient replication on keyspaces using materialized views");

            for (TableMetadata table : current.tables)
                if (!table.indexes.isEmpty())
                    throw new ConfigurationException("Cannot use transient replication on keyspaces using secondary indexes");
        }

        //validateFullReplicas refuses the unsafe changes. This check stays because all nodes have to accept the same
        //statements from the metadata log.
        if (oldFull > newFull && oldTrans > 0)
            throw new ConfigurationException("Can't remove full replicas if there are any transient replicas. You must first remove all transient replicas, then change the # of full replicas, then add back the transient replicas");

        //Don't increase transient replication factor by more than one at a time if changing number of replicas
        //Just like with changing full replicas it's not safe to do this as you could read from too many replicas
        //that don't have the necessary data. W/O transient replication this alteration was allowed and it's not clear
        //if it should be.
        //This is structured so you can convert as many full replicas to transient replicas as you want.
        boolean numReplicasChanged = oldTrans + oldFull != newTrans + newFull;
        if (numReplicasChanged && (newTrans > oldTrans && newTrans != oldTrans + 1))
            throw new ConfigurationException("Can only safely increase number of transients one at a time with incremental repair run in between each time");
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        return new AuditLogContext(AuditLogEntryType.ALTER_KEYSPACE, keyspaceName);
    }

    public String toString()
    {
        return String.format("%s (%s)", getClass().getSimpleName(), keyspaceName);
    }

    public static final class Raw extends RawKeyspaceAwareStatement<AlterKeyspaceStatement>
    {
        private final String keyspaceName;
        private final KeyspaceAttributes attrs;
        private final boolean ifExists;

        public Raw(String keyspaceName, KeyspaceAttributes attrs, boolean ifExists)
        {
            this.keyspaceName = keyspaceName;
            this.attrs = attrs;
            this.ifExists = ifExists;
        }

        @Override
        public AlterKeyspaceStatement prepare(ClientState state, UnaryOperator<String> keyspaceMapper)
        {
            return new AlterKeyspaceStatement(rawCQLStatement, keyspaceMapper.apply(keyspaceName), attrs, ifExists);
        }
    }
}
