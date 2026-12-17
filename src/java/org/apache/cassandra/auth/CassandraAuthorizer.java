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
package org.apache.cassandra.auth;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Enums;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.collect.Table;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.cql3.BatchQueryOptions;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.UntypedResultSet.Row;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * CassandraAuthorizer is an IAuthorizer implementation that keeps
 * user permissions internally in C* using the system_auth.role_permissions
 * table.
 */
public class CassandraAuthorizer implements IAuthorizer
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraAuthorizer.class);

    private static final String ROLE = "role";
    private static final String RESOURCE = "resource";
    private static final String PERMISSIONS = "permissions";

    // a column only DSE's role_permissions has, which stays after the upgrade: its rows may have permissions and
    // resources this release doesn't have
    private static final ColumnIdentifier DSE_GRANTABLES = ColumnIdentifier.getInterned("grantables", true);
    // DSE writes both for GRANT ALL and the permissions of a resource's creator, on data resources; they grant what
    // MODIFY does
    private static final String DSE_UPDATE = "UPDATE";
    private static final String DSE_TRUNCATE = "TRUNCATE";
    // the file of the metadata directory that records that a node runs, or ran, in DSE_5_1 and hasn't filled
    // resource_role_permissons_index yet: DSE 5.1's role_permissions has no column of its own that tells its rows
    @VisibleForTesting
    public static final String DSE_51_INDEX_FILL_OWED = "dse51_resource_role_index_fill_owed";

    // the names of DSE's permissions and resource types already logged as ignored
    private static final Set<String> loggedDseNames = ConcurrentHashMap.newKeySet();

    private SelectStatement authorizeRoleStatement;
    // whether this node filled resource_role_permissons_index with the grants of a system_auth from DSE
    private volatile boolean dseResourceIndexFilled;

    public CassandraAuthorizer()
    {
    }

    // Returns every permission on the resource granted to the user either directly
    // or indirectly via roles granted to the user.
    public Set<Permission> authorize(AuthenticatedUser user, IResource resource)
    {
        try
        {
            if (user.isSuper())
                return resource.applicablePermissions();

            Set<Permission> permissions = EnumSet.noneOf(Permission.class);

            // Even though we only care about the RoleResource here, we use getRoleDetails as
            // it saves a Set creation in RolesCache
            for (Role role: user.getRoleDetails())
                addPermissionsForRole(permissions, resource, role.resource);
            return permissions;
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.debug("Failed to authorize {} for {}", user, resource);
            throw new UnauthorizedException("Unable to perform authorization of permissions: " + e.getMessage(), e);
        }
    }

    public Set<Permission> grant(AuthenticatedUser performer, Set<Permission> permissions, IResource resource, RoleResource grantee)
    throws RequestValidationException, RequestExecutionException
    {
        String roleName = escape(grantee.getRoleName());
        String resourceName = escape(resource.getName());
        Set<Permission> existingPermissions = getExistingPermissions(roleName, resourceName, permissions);
        Set<Permission> nonExistingPermissions = Sets.difference(permissions, existingPermissions);

        if (!nonExistingPermissions.isEmpty())
        {
            modifyRolePermissions(namesOf(nonExistingPermissions), resource, grantee, "+");
            if (hasResourceRoleIndex())
                addLookupEntry(resource, grantee);
        }

        return nonExistingPermissions;
    }

    public Set<Permission> revoke(AuthenticatedUser performer, Set<Permission> permissions, IResource resource, RoleResource revokee)
    throws RequestValidationException, RequestExecutionException
    {
        String roleName = escape(revokee.getRoleName());
        String resourceName = escape(resource.getName());
        Set<Permission> existingPermissions = getExistingPermissions(roleName, resourceName, permissions);

        if (!existingPermissions.isEmpty())
        {
            List<String> names = namesOf(existingPermissions);
            // DSE's pair, which granted MODIFY
            if (existingPermissions.contains(Permission.MODIFY) && resource instanceof DataResource && hasDseRows())
                Collections.addAll(names, DSE_UPDATE, DSE_TRUNCATE);
            modifyRolePermissions(names, resource, revokee, "-");
            if (hasResourceRoleIndex())
                removeLookupEntry(resource, revokee);
        }

        return existingPermissions;
    }

    // Called when deleting a role with DROP ROLE query.
    // Internal hook, so no permission checks are needed here.
    // Executes a logged batch removing the granted premissions
    // for the role as well as the entries from the reverse index
    // table
    public void revokeAllFrom(RoleResource revokee)
    {
        try
        {
            List<CQLStatement> statements = new ArrayList<>();
            if (hasResourceRoleIndex())
            {
                UntypedResultSet rows = process(String.format("SELECT resource FROM %s.%s WHERE role = '%s'",
                                                              SchemaConstants.AUTH_KEYSPACE_NAME,
                                                              AuthKeyspace.ROLE_PERMISSIONS,
                                                              escape(revokee.getRoleName())),
                                                authReadConsistencyLevel());

                for (UntypedResultSet.Row row : rows)
                {
                    statements.add(
                        QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE resource = '%s' AND role = '%s'",
                                                                  SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                  AuthKeyspace.RESOURCE_ROLE_INDEX,
                                                                  escape(row.getString("resource")),
                                                                  escape(revokee.getRoleName())),
                                                    ClientState.forInternalCalls()));
                }
            }

            statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE role = '%s'",
                                                                     SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS,
                                                                     escape(revokee.getRoleName())),
                                                       ClientState.forInternalCalls()));

            executeLoggedBatch(statements);
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.warn(String.format("CassandraAuthorizer failed to revoke all permissions of %s", revokee.getRoleName()), e);
        }
    }

    // Called after a resource is removed (DROP KEYSPACE, DROP TABLE, etc.).
    // Execute a logged batch removing all the permissions for the resource
    // as well as the index table entry
    @Override
    public Set<RoleResource> revokeAllOn(IResource droppedResource)
    {
        Set<RoleResource> affectedRoles = new HashSet<>();
        try
        {
            // the index has none of the grants DSE made until this node filled it
            String query = owesDseResourceIndexFill() && !dseResourceIndexFilled
                           ? String.format("SELECT role FROM %s.%s WHERE resource = '%s' ALLOW FILTERING",
                                           SchemaConstants.AUTH_KEYSPACE_NAME,
                                           AuthKeyspace.ROLE_PERMISSIONS,
                                           escape(droppedResource.getName()))
                           : String.format("SELECT role FROM %s.%s WHERE resource = '%s'",
                                           SchemaConstants.AUTH_KEYSPACE_NAME,
                                           AuthKeyspace.RESOURCE_ROLE_INDEX,
                                           escape(droppedResource.getName()));
            UntypedResultSet rows = process(query, authReadConsistencyLevel());

            List<CQLStatement> statements = new ArrayList<>();
            for (UntypedResultSet.Row row : rows)
            {
                String role = row.getString("role");
                affectedRoles.add(RoleResource.role(role));
                statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE role = '%s' AND resource = '%s'",
                                                                         SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         AuthKeyspace.ROLE_PERMISSIONS,
                                                                         escape(role),
                                                                         escape(droppedResource.getName())),
                                                           ClientState.forInternalCalls()));
            }

            if (hasResourceRoleIndex())
                statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE resource = '%s'",
                                                                         SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         AuthKeyspace.RESOURCE_ROLE_INDEX,
                                                                         escape(droppedResource.getName())),
                                                           ClientState.forInternalCalls()));

            executeLoggedBatch(statements);
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.warn(String.format("CassandraAuthorizer failed to revoke all permissions on %s", droppedResource), e);
        }

        return affectedRoles;
    }

    /**
     * Checks that the specified role has at least one of the expected permissions on the resource.
     *
     * @param roleName the role name
     * @param resourceName the resource name
     * @param expectedPermissions the permissions to check for
     * @return The existing permissions
     */
    private Set<Permission> getExistingPermissions(String roleName,
                                                   String resourceName,
                                                   Set<Permission> expectedPermissions)
    {
        UntypedResultSet rs = process(String.format("SELECT permissions FROM %s.%s WHERE role = '%s' AND resource = '%s'",
                                                    SchemaConstants.AUTH_KEYSPACE_NAME,
                                                    AuthKeyspace.ROLE_PERMISSIONS,
                                                    roleName,
                                                    resourceName),
                                      ConsistencyLevel.LOCAL_ONE);

        if (rs.isEmpty())
            return Collections.emptySet();

        Row one = rs.one();
        // a row written with INSERT outlives its permissions
        if (!one.has(PERMISSIONS))
            return Collections.emptySet();

        Set<Permission> existingPermissions = Sets.newHashSetWithExpectedSize(expectedPermissions.size());
        for (Permission permission : permissions(roleName, resourceName, one.getSet("permissions", UTF8Type.instance)))
        {
            if (expectedPermissions.contains(permission))
                existingPermissions.add(permission);
        }
        return existingPermissions;
    }

    private void executeLoggedBatch(List<CQLStatement> statements)
    throws RequestExecutionException, RequestValidationException
    {
        BatchStatement batch = new BatchStatement(null,
                BatchStatement.Type.LOGGED,
                VariableSpecifications.empty(),
                Lists.newArrayList(Iterables.filter(statements, ModificationStatement.class)),
                Attributes.none());
        processBatch(batch);
    }

    // Add every permission on the resource granted to the role
    private void addPermissionsForRole(Set<Permission> permissions, IResource resource, RoleResource role)
    throws RequestExecutionException, RequestValidationException
    {
        String resourceName = resource.getName();
        QueryOptions options = QueryOptions.forInternalCalls(authReadConsistencyLevel(),
                                                             Lists.newArrayList(ByteBufferUtil.bytes(role.getRoleName()),
                                                                                ByteBufferUtil.bytes(resourceName)));

        ResultMessage.Rows rows = select(authorizeRoleStatement, options);

        UntypedResultSet result = UntypedResultSet.create(rows.result);

        if (!result.isEmpty() && result.one().has(PERMISSIONS))
            permissions.addAll(permissions(role.getRoleName(), resourceName, result.one().getSet(PERMISSIONS, UTF8Type.instance)));
    }

    // Adds or removes permissions, by name, from a role_permissions table (adds if op is "+", removes if op is "-")
    private void modifyRolePermissions(List<String> permissions, IResource resource, RoleResource role, String op)
            throws RequestExecutionException
    {
        process(String.format("UPDATE %s.%s SET permissions = permissions %s {%s} WHERE role = '%s' AND resource = '%s'",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.ROLE_PERMISSIONS,
                              op,
                              "'" + StringUtils.join(permissions, "','") + "'",
                              escape(role.getRoleName()),
                              escape(resource.getName())),
                authWriteConsistencyLevel());
    }

    private static List<String> namesOf(Set<Permission> permissions)
    {
        List<String> names = new ArrayList<>();
        for (Permission permission : permissions)
            names.add(permission.name());
        return names;
    }

    // Removes an entry from the inverted index table (from resource -> role with defined permissions)
    private void removeLookupEntry(IResource resource, RoleResource role) throws RequestExecutionException
    {
        process(String.format("DELETE FROM %s.%s WHERE resource = '%s' and role = '%s'",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.RESOURCE_ROLE_INDEX,
                              escape(resource.getName()),
                              escape(role.getRoleName())),
                authWriteConsistencyLevel());
    }

    // Adds an entry to the inverted index table (from resource -> role with defined permissions)
    private void addLookupEntry(IResource resource, RoleResource role) throws RequestExecutionException
    {
        process(String.format("INSERT INTO %s.%s (resource, role) VALUES ('%s','%s')",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.RESOURCE_ROLE_INDEX,
                              escape(resource.getName()),
                              escape(role.getRoleName())),
                authWriteConsistencyLevel());
    }

    // 'grantee' can be null - in that case everyone's permissions have been requested. Otherwise, only single user's.
    // If the 'performer' requesting 'LIST PERMISSIONS' is not a superuser OR their username doesn't match 'grantee' OR
    // they have no permission to describe all roles OR they have no permission to describe 'grantee', then we throw
    // UnauthorizedException.
    public Set<PermissionDetails> list(AuthenticatedUser performer,
                                       Set<Permission> permissions,
                                       IResource resource,
                                       RoleResource grantee)
    throws RequestValidationException, RequestExecutionException
    {
        if (!performer.isSuper()
            && !performer.isSystem()
            && !performer.getRoles().contains(grantee)
            && !performer.getPermissions(RoleResource.root()).contains(Permission.DESCRIBE)
            && (grantee == null || !performer.getPermissions(grantee).contains(Permission.DESCRIBE)))
            throw new UnauthorizedException(String.format("You are not authorized to view %s's permissions",
                                                          grantee == null ? "everyone" : grantee.getRoleName()));

        if (null == grantee)
            return listPermissionsForRole(permissions, resource, null);

        Set<RoleResource> roles = DatabaseDescriptor.getRoleManager().getRoles(grantee, true);
        Set<PermissionDetails> details = new HashSet<>();
        for (RoleResource role : roles)
            details.addAll(listPermissionsForRole(permissions, resource, role));

        return details;
    }

    private Set<PermissionDetails> listPermissionsForRole(Set<Permission> permissions,
                                                          IResource resource,
                                                          RoleResource role)
    throws RequestExecutionException
    {
        Set<PermissionDetails> details = new HashSet<>();
        for (UntypedResultSet.Row row : process(buildListQuery(resource, role), authReadConsistencyLevel()))
        {
            if (row.has(PERMISSIONS))
            {
                String rowRole = row.getString(ROLE);
                IResource rowResource = null;
                for (Permission permission : permissions(rowRole, row.getString(RESOURCE), row.getSet(PERMISSIONS, UTF8Type.instance)))
                {
                    if (!permissions.contains(permission))
                        continue;
                    if (rowResource == null)
                        rowResource = resource(rowRole, row.getString(RESOURCE));
                    if (rowResource == null)
                        break;
                    details.add(new PermissionDetails(rowRole, rowResource, permission));
                }
            }
        }
        return details;
    }

    private String buildListQuery(IResource resource, RoleResource grantee)
    {
        List<String> vars = Lists.newArrayList(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        List<String> conditions = new ArrayList<>();

        if (resource != null)
        {
            conditions.add("resource = '%s'");
            vars.add(escape(resource.getName()));
        }

        if (grantee != null)
        {
            conditions.add(ROLE + " = '%s'");
            vars.add(escape(grantee.getRoleName()));
        }

        String query = "SELECT " + ROLE + ", resource, permissions FROM %s.%s";

        if (!conditions.isEmpty())
            query += " WHERE " + StringUtils.join(conditions, " AND ");

        if (resource != null && grantee == null)
            query += " ALLOW FILTERING";

        return String.format(query, vars.toArray());
    }


    public Set<DataResource> protectedResources()
    {
        return ImmutableSet.of(DataResource.table(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS));
    }

    public void validateConfiguration() throws ConfigurationException
    {
    }

    public void setup()
    {
        authorizeRoleStatement = prepare(ROLE, AuthKeyspace.ROLE_PERMISSIONS);
        if (StorageCompatibilityMode.current() == StorageCompatibilityMode.DSE_5_1)
            dse51IndexFillOwed().createFileIfNotExists();
        if (fillsDseResourceIndex())
        {
            dseResourceIndexFilled = SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            if (!dseResourceIndexFilled)
                scheduleDseResourceIndexFill();
        }
    }

    /**
     * Whether this node fills resource_role_permissons_index with the grants of a system_auth that came from DSE (see
     * {@link #owesDseResourceIndexFill()}), once it runs in NONE: DSE doesn't maintain the index, which this release adds
     * in NONE.
     */
    @VisibleForTesting
    static boolean fillsDseResourceIndex()
    {
        return owesDseResourceIndexFill() && !ApacheUpgradePath.isOnDsePath();
    }

    /**
     * Whether system_auth came from DSE and this node may not have filled resource_role_permissons_index with its
     * grants: role_permissions has DSE 6's grantables column, or this node ran in DSE_5_1 and hasn't filled it since.
     */
    private static boolean owesDseResourceIndexFill()
    {
        return hasDseRows() || dse51IndexFillOwed().exists();
    }

    private static File dse51IndexFillOwed()
    {
        return new File(DatabaseDescriptor.getMetadataDirectory(), DSE_51_INDEX_FILL_OWED);
    }

    private void scheduleDseResourceIndexFill()
    {
        // as CassandraRoleManager#scheduleSetupTask: the delay gives the node a chance to see its peers
        ScheduledExecutors.optionalTasks.scheduleSelfRecurring(() -> {
            try
            {
                // every live node has the index once they agree on the schema
                if (StorageProxy.isSafeToPerformRead() && Gossiper.instance.waitForSchemaAgreement(0, TimeUnit.MILLISECONDS, () -> true))
                {
                    fillDseResourceIndex();
                    return;
                }
                logger.debug("Filling {}.{} waits for the live nodes to agree on the schema, rescheduling",
                             SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            }
            catch (Exception e)
            {
                logger.info("Filling {}.{} failed, rescheduling", SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX, e);
            }
            scheduleDseResourceIndexFill();
        }, AuthKeyspace.SUPERUSER_SETUP_DELAY, TimeUnit.MILLISECONDS);
    }

    /**
     * Adds an entry to resource_role_permissons_index for each row of role_permissions, and records in this node's
     * built indexes that it did, so that it is done once per node. The entries are written again if it is interrupted,
     * and by each node: grants made meanwhile on nodes in NONE add their own entries, and an entry left by a REVOKE
     * or a DROP made meanwhile only names a role that no longer has a grant on the resource.
     */
    @VisibleForTesting
    void fillDseResourceIndex()
    {
        UntypedResultSet rows = process(String.format("SELECT role, resource FROM %s.%s",
                                                      SchemaConstants.AUTH_KEYSPACE_NAME,
                                                      AuthKeyspace.ROLE_PERMISSIONS),
                                        authReadConsistencyLevel());
        for (UntypedResultSet.Row row : rows)
        {
            process(String.format("INSERT INTO %s.%s (resource, role) VALUES ('%s','%s')",
                                  SchemaConstants.AUTH_KEYSPACE_NAME,
                                  AuthKeyspace.RESOURCE_ROLE_INDEX,
                                  escape(row.getString(RESOURCE)),
                                  escape(row.getString(ROLE))),
                    authWriteConsistencyLevel());
        }
        SystemKeyspace.setIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        dse51IndexFillOwed().deleteIfExists();
        dseResourceIndexFilled = true;
        logger.info("Filled {}.{} with the {} rows of {}.{}", SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX,
                    rows.size(), SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
    }

    private SelectStatement prepare(String entityname, String permissionsTable)
    {
        String query = String.format("SELECT permissions FROM %s.%s WHERE %s = ? AND resource = ?",
                                     SchemaConstants.AUTH_KEYSPACE_NAME,
                                     permissionsTable,
                                     entityname);
        return (SelectStatement) QueryProcessor.getStatement(query, ClientState.forInternalCalls());
    }

    // We only worry about one character ('). Make sure it's properly escaped.
    private String escape(String name)
    {
        return StringUtils.replace(name, "'", "''");
    }

    ResultMessage.Rows select(SelectStatement statement, QueryOptions options)
    {
        return statement.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * This is exposed so we can override the consistency level for tests that are single node
     */
    @VisibleForTesting
    UntypedResultSet process(String query, ConsistencyLevel cl) throws RequestExecutionException
    {
        return QueryProcessor.process(query, cl);
    }

    void processBatch(BatchStatement statement)
    {
        QueryOptions options = QueryOptions.forInternalCalls(authWriteConsistencyLevel(), Collections.emptyList());
        QueryProcessor.instance.processBatch(statement,
                                             QueryState.forInternalCalls(),
                                             BatchQueryOptions.withoutPerStatementVariables(options),
                                             Dispatcher.RequestTime.forImmediateExecution());
    }

    public static ConsistencyLevel authWriteConsistencyLevel()
    {
        return AuthProperties.instance.getWriteConsistencyLevel();
    }

    public static ConsistencyLevel authReadConsistencyLevel()
    {
        return AuthProperties.instance.getReadConsistencyLevel();
    }

    /**
     * Get an initial set of permissions to load into the PermissionsCache at startup
     * @return map of User/Resource -> Permissions for cache initialisation
     */
    public Supplier<Map<Pair<AuthenticatedUser, IResource>, Set<Permission>>> bulkLoader()
    {
        return () ->
        {
            Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> entries = new HashMap<>();
            String cqlTemplate = "SELECT %s, %s, %s FROM %s.%s";

            logger.info("Warming permissions cache from role_permissions table");
            UntypedResultSet results = process(String.format(cqlTemplate,
                                                             ROLE, RESOURCE, PERMISSIONS,
                                                             SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS),
                                                             AuthProperties.instance.getReadConsistencyLevel());

            // role_name -> (resource, permissions)
            Table<String, IResource, Set<Permission>> individualRolePermissions = HashBasedTable.create();
            results.forEach(row -> {
                if (row.has(PERMISSIONS))
                {
                    String role = row.getString(ROLE);
                    IResource resource = resource(role, row.getString(RESOURCE));
                    if (resource != null)
                        individualRolePermissions.put(role, resource, permissions(role, row.getString(RESOURCE), row.getSet(PERMISSIONS, UTF8Type.instance)));
                }
            });

            // Iterate all user level roles in the system and accumulate the permissions of their granted roles
            Roles.getAllRoles().forEach(roleResource -> {
                // If the role has login priv, accumulate the permissions of all its granted roles
                if (Roles.canLogin(roleResource))
                {
                    // Structure to accumulate the resource -> permission mappings for the closure of granted roles
                    Map<IResource, ImmutableSet.Builder<Permission>> userPermissions = new HashMap<>();
                    BiConsumer<IResource, Set<Permission>> accumulator = accumulator(userPermissions);

                    // For each role granted to this primary, lookup the specific resource/permissions grants
                    // we read in the first step. We'll accumlate those in the userPermissions map, which we'll turn
                    // into cache entries when we're done.
                    // Note: we need to provide a default empty set of permissions for roles without any explicitly
                    // granted to them (e.g. superusers or roles with no direct perms).
                    Roles.getRoleDetails(roleResource).forEach(grantedRole ->
                                                               individualRolePermissions.rowMap()
                                                                                        .getOrDefault(grantedRole.resource.getRoleName(), Collections.emptyMap())
                                                                                        .forEach(accumulator));

                    // Having iterated all the roles granted to this user, finalize the transitive permissions
                    // (i.e. turn them into entries for the PermissionsCache)
                    userPermissions.forEach((resource, builder) -> entries.put(cacheKey(roleResource, resource),
                                                                               builder.build()));
                }
            });

            return entries;
        };
    }

    // Helper function to group the transitive set of permissions granted
    // to user by the specific resources to which they apply
    private static BiConsumer<IResource, Set<Permission>> accumulator(Map<IResource, ImmutableSet.Builder<Permission>> accumulator)
    {
        return (resource, permissions) -> accumulator.computeIfAbsent(resource, k -> new ImmutableSet.Builder<>()).addAll(permissions);
    }

    /**
     * The permissions of a role_permissions row. The names this release doesn't have, which only DSE writes, such as
     * those it grants every role's creator, are ignored and logged once each. In a system_auth that came from DSE 6
     * (see {@link #hasDseRows()}), DSE's {@code UPDATE} and {@code TRUNCATE} on a data resource together are read as
     * {@code MODIFY}, which grants what they grant, and one alone, which grants less than {@code MODIFY}, is ignored.
     */
    private static Set<Permission> permissions(String role, String resource, Set<String> permissionNames)
    {
        Set<Permission> permissions = EnumSet.noneOf(Permission.class);
        boolean dsePair = resource.startsWith(DataResource.root().getName()) && hasDseRows();
        for (String name : permissionNames)
        {
            Permission permission = Enums.getIfPresent(Permission.class, name).orNull();
            if (permission != null)
                permissions.add(permission);
            else if (!(dsePair && (DSE_UPDATE.equals(name) || DSE_TRUNCATE.equals(name))) && loggedDseNames.add(name))
                logger.warn("Ignoring the permission {} of role {} on {} in {}.{}, which this release doesn't have (logged once per permission)",
                            name, role, resource, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        }
        if (dsePair && permissionNames.contains(DSE_UPDATE) && permissionNames.contains(DSE_TRUNCATE))
            permissions.add(Permission.MODIFY);
        else if (dsePair && (permissionNames.contains(DSE_UPDATE) || permissionNames.contains(DSE_TRUNCATE)) && !permissions.contains(Permission.MODIFY)
                 && loggedDseNames.add(DSE_UPDATE + '|' + DSE_TRUNCATE))
            logger.warn("Ignoring DSE's permission {} of role {} on {} in {}.{}, granted without {}: grant MODIFY instead (logged once)",
                        permissionNames.contains(DSE_UPDATE) ? DSE_UPDATE : DSE_TRUNCATE, role, resource, SchemaConstants.AUTH_KEYSPACE_NAME,
                        AuthKeyspace.ROLE_PERMISSIONS, permissionNames.contains(DSE_UPDATE) ? DSE_TRUNCATE : DSE_UPDATE);
        return permissions;
    }

    /**
     * The resource of a role_permissions row; null, logged once per resource type, for a resource this release doesn't
     * have or can't parse, which only DSE writes, such as a function of a type this release doesn't have.
     */
    @Nullable
    private static IResource resource(String role, String name)
    {
        try
        {
            return Resources.fromName(name);
        }
        catch (RuntimeException e)
        {
            String type = name.contains("/") ? name.substring(0, name.indexOf('/')) : name;
            if (loggedDseNames.add(type + '/'))
                logger.warn("Ignoring the permissions of role {} on {} in {}.{}, on a resource this release doesn't have " +
                            "(logged once per resource type)", role, name, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
            return null;
        }
    }

    /**
     * Whether role_permissions has DSE's grantables column: system_auth came from DSE 6.
     */
    private static boolean hasDseRows()
    {
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        return table != null && table.getColumn(DSE_GRANTABLES) != null;
    }

    /**
     * Whether resource_role_permissons_index exists, which a system_auth that came from DSE has only once a node runs in
     * NONE. The grants made without it are found by filtering role_permissions until the node fills the index (see
     * {@link #fillDseResourceIndex()}).
     */
    private static boolean hasResourceRoleIndex()
    {
        return Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX) != null;
    }

    private static Pair<AuthenticatedUser, IResource> cacheKey(RoleResource role, IResource resource)
    {
        return cacheKey(role.getRoleName(), resource);
    }

    private static Pair<AuthenticatedUser, IResource> cacheKey(String roleName, IResource resource)
    {
        return Pair.create(new AuthenticatedUser(roleName), resource);
    }
}
