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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.PermissionsManagementStatement;
import org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.*;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Event.SchemaChange;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static com.google.common.collect.Iterables.isEmpty;
import static org.apache.cassandra.schema.KeyspaceMetadata.validateKeyspaceName;

public abstract class AlterSchemaStatement implements CQLStatement.SingleKeyspaceCqlStatement, SchemaTransformation
{
    private final String rawCQLStatement;
    protected String keyspaceName; // name of the keyspace affected by the statement
    protected ClientState state;

    protected AlterSchemaStatement(String queryString, String keyspaceName)
    {
        this.rawCQLStatement = queryString;
        this.keyspaceName = keyspaceName;
    }

    @Override
    public String getRawCQLStatement()
    {
        return rawCQLStatement;
    }

    public void validate(ClientState state)
    {
        // validation is performed while executing the statement, in apply()

        // Cache our ClientState for use by guardrails
        this.state = state;
    }

    @Override
    public ResultMessage execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        return execute(state, false);
    }

    @Override
    public String keyspace()
    {
        return keyspaceName;
    }

    public void overrideKeyspace(Function<String, String> overrideKeyspace)
    {
        this.keyspaceName = overrideKeyspace.apply(keyspaceName);
    }

    public ResultMessage executeLocally(QueryState state, QueryOptions options)
    {
        return execute(state, true);
    }

    /**
     * TODO: document
     */
    abstract SchemaChange schemaChangeEvent(KeyspacesDiff diff);

    /**
     * Schema alteration may result in a new database object (keyspace, table, role, function) being created capable of
     * having permissions GRANTed on it. The creator of the object (the primary role assigned to the AuthenticatedUser
     * performing the operation) is automatically granted ALL applicable permissions on the object. This is a hook for
     * subclasses to override in order indicate which resources to to perform that grant on when the statement is executed.
     *
     * Only called if the transformation resulted in a non-empty diff.
     */
    Set<IResource> createdResources(KeyspacesDiff diff)
    {
        return ImmutableSet.of();
    }

    /**
     * Schema alteration might produce a client warning (e.g. a warning to run full repair when increading RF of a keyspace).
     * This method should be used to generate them instead of calling warn() in transformation code.
     *
     * Only called if the transformation resulted in a non-empty diff.
     */
    Set<String> clientWarnings(KeyspacesDiff diff)
    {
        return ImmutableSet.of();
    }

    public ResultMessage execute(QueryState state, boolean locally)
    {
        if (SchemaConstants.isLocalSystemKeyspace(keyspaceName))
            throw ire("System keyspace '%s' is not user-modifiable", keyspaceName);

        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(keyspaceName);
        if (null != keyspace && keyspace.isVirtual())
            throw ire("Virtual keyspace '%s' is not user-modifiable", keyspaceName);

        validateKeyspaceName(keyspaceName, AlterSchemaStatement::ire);

        List<InetAddressAndPort> missing = ApacheUpgradePath.membersMissingSchemaChanges();
        if (!locally && !missing.isEmpty())
            throw ire("Refused in %s while the members %s are down or of unknown version: DSE nodes don't answer the schema " +
                      "pulls of the nodes of this release, which get a change they missed only from each other. Retry once " +
                      "every node is up.", ApacheUpgradePath.dsePathDescription(), missing);

        List<InetAddressAndPort> withoutModes = ApacheUpgradePath.membersWithoutModes();
        if (!withoutModes.isEmpty())
            throw ire("Refused while the Apache upgrade path is active, as the members %s don't advertise their " +
                      "storage_compatibility_mode and may be Apache Cassandra nodes, which pull schema only from nodes at " +
                      "messaging version %d. Run it on a node in storage_compatibility_mode %s or on an Apache " +
                      "Cassandra node, or retry once these nodes advertise their mode.",
                      withoutModes, MessagingService.VERSION_50, StorageCompatibilityMode.CASSANDRA_5);

        SchemaTransformation transformation = this;
        if (ApacheUpgradePath.checksSchemaChanges())
            transformation = compatibleWith(SchemaCompatibility.Target.APACHE_5_0, "while the Apache upgrade path is active");
        else if (ApacheUpgradePath.mayHaveDseModeNodes())
            transformation = compatibleWith(ApacheUpgradePath.dseSchemaTarget(), "in " + ApacheUpgradePath.dsePathDescription());
        else if (!locally && ApacheUpgradePath.mayHaveAnyDseModeNodes())
            throw ire("Schema changes are refused in %s", ApacheUpgradePath.dsePathDescription());
        if (ApacheUpgradePath.isOnDsePath())
            transformation = withoutViewChanges(transformation);
        SchemaTransformationResult result = Schema.instance.transform(transformation, locally);

        clientWarnings(result.diff).forEach(ClientWarn.instance::warn);

        if (result.diff.isEmpty())
            return new ResultMessage.Void();

        /*
         * When a schema alteration results in a new db object being created, we grant permissions on the new
         * object to the user performing the request if:
         * - the user is not anonymous
         * - the configured IAuthorizer supports granting of permissions (not all do, AllowAllAuthorizer doesn't and
         *   custom external implementations may not)
         */
        AuthenticatedUser user = state.getClientState().getUser();
        if (null != user && !user.isAnonymous())
            createdResources(result.diff).forEach(r -> grantPermissionsOnResource(r, user));

        return new ResultMessage.SchemaChange(schemaChangeEvent(result.diff));
    }

    /**
     * This statement's transformation, refused when its result has elements {@code target} doesn't read or accept.
     *
     * @param when when the refusal applies, such as "while the Apache upgrade path is active"
     */
    private SchemaTransformation compatibleWith(SchemaCompatibility.Target target, String when)
    {
        return schema -> {
            Keyspaces after = apply(schema);
            List<String> incompatibilities = SchemaCompatibility.incompatibilities(target, schema, after);
            if (!incompatibilities.isEmpty())
                throw ire("Refused %s, as %s doesn't support: %s", when, target, String.join("; ", incompatibilities));
            return after;
        };
    }

    /**
     * The transformation, refused when it creates, alters or drops a materialized view, drops a keyspace with views,
     * or alters or drops a table with views, as a change of a type the view uses does: DSE nodes apply their own rules
     * to such changes.
     */
    private static SchemaTransformation withoutViewChanges(SchemaTransformation transformation)
    {
        return schema -> {
            Keyspaces after = transformation.apply(schema);
            KeyspacesDiff diff = Keyspaces.diff(schema, after);
            List<String> refused = new ArrayList<>();
            for (KeyspaceMetadata keyspace : diff.dropped)
            {
                if (!keyspace.views.isEmpty())
                    refused.add("keyspace " + keyspace.name + ", which has materialized views");
            }
            for (KeyspaceMetadata.KeyspaceDiff keyspace : diff.altered)
            {
                Iterable<ViewMetadata> alteredViews = Iterables.transform(keyspace.views.altered, view -> view.before);
                for (ViewMetadata view : Iterables.concat(keyspace.views.created, keyspace.views.dropped, alteredViews))
                    refused.add("materialized view " + view.metadata);
                Iterable<TableMetadata> alteredTables = Iterables.transform(keyspace.tables.altered, table -> table.before);
                for (TableMetadata table : Iterables.concat(keyspace.tables.dropped, alteredTables))
                {
                    if (!isEmpty(keyspace.before.views.forTable(table.id)))
                        refused.add("table " + table + ", which has materialized views");
                }
            }
            if (!refused.isEmpty())
                throw ire("Refused in %s, as DSE nodes apply their own rules to changes of materialized views and of their base " +
                          "tables: %s. Make it once every node runs in storage_compatibility_mode NONE.",
                          ApacheUpgradePath.dsePathDescription(), String.join("; ", refused));
            return after;
        };
    }

    protected void validateDefaultTimeToLive(TableParams params)
    {
        if (params.defaultTimeToLive == 0
            && !SchemaConstants.isSystemKeyspace(keyspaceName)
            && TimeWindowCompactionStrategy.class.isAssignableFrom(params.compaction.klass()))
            Guardrails.zeroTTLOnTWCSEnabled.ensureEnabled(state);
    }

    private void grantPermissionsOnResource(IResource resource, AuthenticatedUser user)
    {
        // as GRANT ALL
        Set<Permission> permissions = Sets.difference(resource.applicablePermissions(), PermissionsManagementStatement.notInAll());
        try
        {
            DatabaseDescriptor.getAuthorizer()
                              .grant(AuthenticatedUser.SYSTEM_USER,
                                     permissions,
                                     resource,
                                     user.getPrimaryRole());
        }
        catch (UnsupportedOperationException e)
        {
            // not a problem - grant is an optional method on IAuthorizer
        }
    }

    static InvalidRequestException ire(String format, Object... args)
    {
        return new InvalidRequestException(String.format(format, args));
    }

    public static interface WithKeyspaceAttributes
    {
        Object getAttribute(String key);

        void overrideAttribute(String oldKey, String newKey, String newValue);

        void overrideAttribute(String oldKey, String newKey, Map<String, String> newValue);
    }
}
