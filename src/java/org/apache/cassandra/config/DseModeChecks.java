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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AllowAllCIDRAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.MutualTlsAuthenticator;
import org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.WhereClause.ExpressionElement;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.view.ViewColumns;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.NoopIndex;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.SnappyCompressor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.IMMUTABLE_SAI_COMPONENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;

/**
 * Checks of a node in a DSE mode ({@link StorageCompatibilityMode#isAnyDse()}): settings with which it would write
 * sstables, commit log segments or hints DSE doesn't read, run a Paxos variant other than the one DSE runs or encrypt
 * internode connections as DSE nodes don't accept, and, at start, what it can't keep beside
 * DSE's schema and system_auth.
 */
public final class DseModeChecks
{
    private static final Logger logger = LoggerFactory.getLogger(DseModeChecks.class);

    // why a stream session other than repair isn't available in the DSE modes, whatever the peer
    public static final String STREAMS_ONLY_FOR_REPAIR = "nodes in a DSE mode stream only for repair";

    // what DSE's RESTRICT, row-level grants and RESTRICT ROWS leave in system_auth and the schema
    private static final String DSE_RESTRICTED = "restricted";
    private static final String DSE_ROWS_RESOURCE = "rows/";
    private static final String DSE_ROW_LEVEL_ACCESS_CONTROL = "DSE_RLACA";
    // the compaction strategies of DSE that dse_table_features_enabled keeps
    private static final Set<String> DSE_TABLE_FEATURE_STRATEGIES = ImmutableSet.of("TieredCompactionStrategy", "MemoryOnlyStrategy", "CFSCompactionStrategy");
    // the compressors DSE has
    private static final Set<String> DSE_COMPRESSORS = ImmutableSet.of(LZ4Compressor.class.getName(),
                                                                       SnappyCompressor.class.getName(),
                                                                       DeflateCompressor.class.getName());

    private DseModeChecks()
    {
    }

    /**
     * Throws if the configuration encrypts internode connections as DSE nodes don't accept or, naming each setting,
     * if it makes the node write sstables, commit log segments or hints DSE doesn't read or run another Paxos variant
     * than v1.
     */
    static void validateConfiguration(Config conf)
    {
        validateInternodeEncryption(conf.server_encryption_options);

        List<String> refused = new ArrayList<>();

        if (!"CRC32".equalsIgnoreCase(SSTABLE_CHECKSUM_TYPE.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_CHECKSUM_TYPE.getKey(), SSTABLE_CHECKSUM_TYPE.getString()));
        // DSE has neither the adaptive nor the no-op compressor
        if (conf.flush_compression == Config.FlushCompression.adaptive || conf.flush_compression == Config.FlushCompression.none)
            refused.add("flush_compression: " + conf.flush_compression);
        if (!SSTABLE_COMPRESSION_SELECTOR_CLASS.getDefaultValue().equals(SSTABLE_COMPRESSION_SELECTOR_CLASS.getString()))
            refused.add(String.format("-D%s=%s", SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey(), SSTABLE_COMPRESSION_SELECTOR_CLASS.getString()));
        // the SAI version of the mode is the one the DSE release reads
        if (SAI_CURRENT_VERSION.isPresent())
            refused.add(String.format("-D%s=%s", SAI_CURRENT_VERSION.getKey(), SAI_CURRENT_VERSION.getString()));
        if (!SAI_VERSION_SELECTOR_CLASS.getString().isEmpty())
            refused.add(String.format("-D%s=%s", SAI_VERSION_SELECTOR_CLASS.getKey(), SAI_VERSION_SELECTOR_CLASS.getString()));
        // SAI components named with a build generation, as DSE never names them
        if (IMMUTABLE_SAI_COMPONENTS.getBoolean())
            refused.add(String.format("-D%s=true", IMMUTABLE_SAI_COMPONENTS.getKey()));
        if (conf.local_system_data_file_directory != null)
            refused.add("local_system_data_file_directory, as DSE reads its system tables only from the data directories");
        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            if (!(format instanceof BigFormat || format instanceof BtiFormat))
                refused.add("sstable format " + format.name() + " of " + format.getClass().getName());
        }
        if (conf.commitlog_compression != null && !Strings.isNullOrEmpty(conf.commitlog_compression.class_name)
            && !isDseCompressor(conf.commitlog_compression))
            refused.add("commitlog_compression: " + conf.commitlog_compression.class_name);
        // unlike the commit log, hints don't treat a compressor without a class as no compression
        if (conf.hints_compression != null && Strings.isNullOrEmpty(conf.hints_compression.class_name))
            refused.add("hints_compression: no compressor class");
        else if (conf.hints_compression != null && !isDseCompressor(conf.hints_compression))
            refused.add("hints_compression: " + conf.hints_compression.class_name);
        if (conf.transparent_data_encryption_options.enabled)
            refused.add("transparent_data_encryption_options.enabled: true");
        if (conf.paxos_variant != Config.PaxosVariant.v1)
            refused.add("paxos_variant: " + conf.paxos_variant);

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't allow settings with which this node would " +
                                                           "write sstables, commit log segments or hints DSE can't read or run another " +
                                                           "Paxos variant than DSE's v1: %s",
                                                           DatabaseDescriptor.getStorageCompatibilityMode(), String.join("; ", refused)),
                                             false);
    }

    /**
     * Throws, naming them, if a node from DSE (see {@link ApacheUpgradePath#dseModeRecorded()}), starting after its
     * schema has loaded, has tables on DSE's TieredCompactionStrategy, MemoryOnlyStrategy or CFSCompactionStrategy or
     * DSE's SASI indexes without dse_table_features_enabled, which keeps them as they are once the node runs in NONE.
     */
    public static void validateDseTableFeatures()
    {
        StorageCompatibilityMode recorded = ApacheUpgradePath.dseModeRecorded();
        if (recorded == null || DatabaseDescriptor.isDseTableFeaturesEnabled())
            return;

        List<String> found = dseTableFeatures(Schema.instance.distributedKeyspaces());
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!found.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't start with %s without " +
                                                           "dse_table_features_enabled: true, which keeps them as they are; keep it once the node " +
                                                           "runs in storage_compatibility_mode NONE",
                                                           mode == recorded ? mode : mode + " after " + recorded, String.join("; ", found)),
                                             false);
    }

    /**
     * The tables and views of {@code keyspaces} on DSE's TieredCompactionStrategy, MemoryOnlyStrategy or
     * CFSCompactionStrategy, and DSE's SASI indexes, each named: what dse_table_features_enabled keeps.
     */
    public static List<String> dseTableFeatures(Iterable<KeyspaceMetadata> keyspaces)
    {
        List<String> found = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tablesAndViews())
            {
                String strategy = table.params.compaction.klass().getSimpleName();
                if (DSE_TABLE_FEATURE_STRATEGIES.contains(strategy))
                    found.add(strategy + (table.isView() ? " view " : " table ") + table);
                for (IndexMetadata index : table.indexes)
                {
                    if (index.isCustom() && NoopIndex.DSE_SASI_INDEX.equals(index.getIndexClassName()))
                        found.add("SASI index " + keyspace.name + '.' + index.name);
                }
            }
        }
        return found;
    }

    private static boolean isDseCompressor(ParameterizedClass compression)
    {
        return DSE_COMPRESSORS.contains(CompressionParams.expandCompressorName(compression.class_name));
    }

    /**
     * Throws, naming each, if a node on the DSE upgrade path (see {@link ApacheUpgradePath#isOnDsePath()}) starting
     * after its schema has loaded, before it opens its tables and replays its commit log, has a materialized view it
     * can't maintain as DSE does or that this node hasn't finished building, a network or CIDR authorizer or a mutual
     * TLS authenticator (their tables are added in NONE), or ignores index classes it doesn't have (the indexes DSE
     * maintains would stop being maintained).
     * It also refuses auto-repair scheduling, as schema changes would write its table option, which DSE doesn't have.
     */
    public static void validateStart()
    {
        if (!ApacheUpgradePath.isOnDsePath())
            return;

        List<String> refused = viewProblems(Schema.instance.distributedKeyspaces(),
                                            SystemKeyspace::isViewBuilt,
                                            (keyspace, view) -> !SystemKeyspace.getViewBuildStatus(keyspace, view).isEmpty());
        if (!(DatabaseDescriptor.getNetworkAuthorizer() instanceof AllowAllNetworkAuthorizer))
            refused.add("network_authorizer " + DatabaseDescriptor.getNetworkAuthorizer().getClass().getName());
        if (!(DatabaseDescriptor.getCIDRAuthorizer() instanceof AllowAllCIDRAuthorizer))
            refused.add("cidr_authorizer " + DatabaseDescriptor.getCIDRAuthorizer().getClass().getName());
        if (DatabaseDescriptor.getAuthenticator() instanceof MutualTlsAuthenticator || DatabaseDescriptor.getAuthenticator() instanceof MutualTlsWithPasswordFallbackAuthenticator)
            refused.add("authenticator " + DatabaseDescriptor.getAuthenticator().getClass().getName());
        if (INDEX_UNKNOWN_IGNORE.getBoolean())
            refused.add(String.format("-D%s=true", INDEX_UNKNOWN_IGNORE.getKey()));
        if (DatabaseDescriptor.getAutoRepairConfig().isAutoRepairSchedulingEnabled())
            refused.add("auto_repair.enabled: true");

        if (!refused.isEmpty())
            throw new ConfigurationException(String.format("%s doesn't start with %s: let views finish building before the upgrade and drop " +
                                                           "those this release can't maintain, set these authorizers and authenticators, " +
                                                           "ignore unknown index classes and schedule auto-repair only once every node runs in " +
                                                           "storage_compatibility_mode NONE",
                                                           ApacheUpgradePath.dsePathDescription(), String.join("; ", refused)),
                                             false);
    }

    /**
     * The materialized views of {@code keyspaces} a node on the DSE upgrade path doesn't start with, each named with
     * why; {@code built} and {@code building} tell, by keyspace and view name, whether the node has built the view and
     * whether it is building it.
     */
    public static List<String> viewProblems(Iterable<KeyspaceMetadata> keyspaces, BiPredicate<String, String> built, BiPredicate<String, String> building)
    {
        List<String> problems = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (ViewMetadata view : keyspace.views)
            {
                String problem = viewProblem(keyspace, view, built, building);
                if (problem != null)
                    problems.add("materialized view " + keyspace.name + '.' + view.name() + ' ' + problem);
            }
        }
        return problems;
    }

    /**
     * Why this node can't keep maintaining a view as DSE did, or null if it can. It maintains the views of DSE's legacy
     * format, which DSE 6.0 and earlier created, as Apache Cassandra does, and those of DSE 6.7's format as DSE does,
     * when their stored hidden and required columns are those DSE derives from the view's definition, but not legacy
     * views DSE created with more than one regular base column in their primary key, nor views that filter with LIKE
     * or OR. It doesn't start building a view either.
     */
    @Nullable
    private static String viewProblem(KeyspaceMetadata keyspace, ViewMetadata view, BiPredicate<String, String> built, BiPredicate<String, String> building)
    {
        if (!built.test(keyspace.name, view.name()))
            return "isn't built on this node";
        if (building.test(keyspace.name, view.name()))
            return "is being built on this node";

        TableMetadata base = keyspace.tables.getNullable(view.baseTableId);
        if (base == null)
            return "has no base table of id " + view.baseTableId;
        // DSE takes LIKE in a view's filter with a SASI index, and this release can't evaluate it there
        if (anyElement(view.whereClause.root(), DseModeChecks::hasLike))
            return "filters with LIKE";
        // DSE evaluates OR in a view's filter as AND, and this release as OR
        if (anyElement(view.whereClause.root(), ExpressionElement::isDisjunction))
            return "filters with OR";
        ViewColumns columns = ViewColumns.create(base, view);
        if (view.isDseFormat())
        {
            List<String> problems = columns.storedColumnProblems();
            return problems.isEmpty() ? null : "doesn't have the columns DSE derives for it: " + String.join(", ", problems);
        }
        if (columns.regularBaseColumnsInViewPrimaryKey().size() > 1)
            return "has more than one regular base column in its primary key";
        return null;
    }

    private static boolean anyElement(ExpressionElement element, Predicate<ExpressionElement> predicate)
    {
        if (predicate.test(element))
            return true;
        for (ExpressionElement child : element.operations())
        {
            if (anyElement(child, predicate))
                return true;
        }
        return false;
    }

    private static boolean hasLike(ExpressionElement element)
    {
        for (Relation relation : element.relations())
        {
            if (relation.operator().isLike())
                return true;
        }
        return false;
    }

    /**
     * Throws, naming each, if a node in a DSE mode starting after its commit log replay finds DSE access restrictions in
     * its replica of system_auth or in its schema, which this release doesn't enforce: a RESTRICT, a row-level grant or
     * a table or view restricted to rows.
     */
    public static void validateAccessControls()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isAnyDse())
            return;

        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        Iterable<UntypedResultSet.Row> rows = permissions == null
                                              ? Collections.emptyList()
                                              : QueryProcessor.executeInternalWithPaging(permissionsQuery(permissions.getColumn(ColumnIdentifier.getInterned(DSE_RESTRICTED, true)) != null),
                                                                                         PageSize.inRows(1000));
        List<String> found = accessRestrictions(rows, Schema.instance.distributedKeyspaces());

        if (!found.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't start while DSE access restrictions, which this release " +
                                                           "doesn't enforce, are in system_auth or the schema: remove them on DSE with UNRESTRICT, " +
                                                           "REVOKE ... ROWS and UNRESTRICT ROWS before the upgrade: %s",
                                                           mode, String.join("; ", found)),
                                             false);
    }

    /**
     * The query of the grants {@link #accessRestrictions} reads, with DSE's {@code restricted} column if the table has
     * it: DSE 5.1 has row-level grants but no RESTRICT.
     */
    public static String permissionsQuery(boolean restricts)
    {
        return String.format("SELECT role, resource, permissions%s FROM %s.%s",
                             restricts ? ", " + DSE_RESTRICTED : "", SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
    }

    /**
     * The DSE access restrictions in the rows of {@link #permissionsQuery} and the tables and views of
     * {@code keyspaces}, each named: a RESTRICT, a row-level grant or a table or view restricted to rows.
     */
    public static List<String> accessRestrictions(Iterable<UntypedResultSet.Row> permissions, Iterable<KeyspaceMetadata> keyspaces)
    {
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : permissions)
        {
            String grant = " on " + row.getString("resource") + " of role " + row.getString("role");
            if (row.has(DSE_RESTRICTED) && !row.getSet(DSE_RESTRICTED, UTF8Type.instance).isEmpty())
                found.add("RESTRICT " + String.join(", ", row.getSet(DSE_RESTRICTED, UTF8Type.instance)) + grant);
            if (row.getString("resource").startsWith(DSE_ROWS_RESOURCE) && row.has("permissions") && !row.getSet("permissions", UTF8Type.instance).isEmpty())
                found.add("row-level grant of " + String.join(", ", row.getSet("permissions", UTF8Type.instance)) + grant);
        }
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tablesAndViews())
            {
                if (table.params.extensions.containsKey(DSE_ROW_LEVEL_ACCESS_CONTROL))
                    found.add("RESTRICT ROWS on " + table);
            }
        }
        return found;
    }

    /**
     * Every encrypted outbound connection dials ssl_storage_port, where DSE 6.8 and 5.1 accept TLS and DSE 6.9 connects,
     * and never falls back to plain text, which DSE nodes refuse there.
     */
    private static void validateInternodeEncryption(EncryptionOptions.ServerEncryptionOptions encryption)
    {
        if (encryption.internode_encryption == EncryptionOptions.ServerEncryptionOptions.InternodeEncryption.none)
            return;
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (encryption.isExplicitlyOptional())
            throw new ConfigurationException(String.format("server_encryption_options.optional isn't allowed in storage_compatibility_mode %s: DSE nodes accept no plain text on ssl_storage_port",
                                                           mode),
                                             false);
    }

    /**
     * Whether this node listens for TLS on ssl_storage_port, as with legacy_ssl_storage_port_enabled: nodes in a DSE
     * mode dial it for every encrypted connection, so a node in a DSE mode, or in UPGRADING after one, listens there
     * when it encrypts internode connections and the port isn't storage_port.
     */
    public static boolean listensOnSslStoragePort(EncryptionOptions.ServerEncryptionOptions encryption)
    {
        return ApacheUpgradePath.isOnDsePathByRecord()
               && encryption.internode_encryption != EncryptionOptions.ServerEncryptionOptions.InternodeEncryption.none
               && DatabaseDescriptor.getSSLStoragePort() != DatabaseDescriptor.getStoragePort();
    }

    /**
     * Why the operations that stream with other nodes, other than repair, aren't available in the DSE modes.
     */
    public static String streamingRefusal()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.DSE_5_1
               ? "DSE 5.1 nodes don't stream with this release"
               : "DSE 6.8 and 6.9 nodes stream with this release only for repair";
    }

    /**
     * Throws if this node runs in a DSE mode, in which {@code operation} isn't available, as {@code reason} says.
     */
    public static void refuseInDseMode(String operation, String reason)
    {
        String refusal = refusalInDseMode(operation, reason);
        if (refusal != null)
            throw new UnsupportedOperationException(refusal);
    }

    /**
     * Throws if this node, starting in a DSE mode, would bootstrap or replace a node, for which DSE nodes don't stream
     * with it.
     */
    public static void refuseStartInDseMode(String operation)
    {
        String refusal = refusalInDseMode(operation, streamingRefusal());
        if (refusal != null)
            throw new ConfigurationException(refusal, false);
    }

    /**
     * Why {@code operation} isn't available, as {@code reason} says, if this node runs in a DSE mode; null otherwise.
     */
    @Nullable
    public static String refusalInDseMode(String operation, String reason)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isAnyDse())
            return null;
        return String.format("%s isn't available in storage_compatibility_mode %s, as %s: run it once every node runs in " +
                             "storage_compatibility_mode %s", operation, mode, reason, StorageCompatibilityMode.NONE);
    }

    /**
     * Logs a warning if this node runs in a DSE mode, where {@code operation}, which streams nothing, stays available.
     */
    public static void warnInDseMode(String operation, Object nodes)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode.isAnyDse())
            logger.warn("{} of {} in storage_compatibility_mode {}: nothing is streamed, so the ranges of the removed nodes " +
                        "keep fewer replicas until a full repair", operation, nodes, mode);
    }

    /**
     * Throws if the node runs in a DSE mode and {@code variant} isn't v1: DSE runs Paxos v1, and v1 without
     * linearizable reads breaks the linearizability of the lightweight transactions DSE nodes coordinate.
     */
    public static void validatePaxosVariant(Config.PaxosVariant variant)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode.isAnyDse() && variant != Config.PaxosVariant.v1)
            throw new IllegalArgumentException(String.format("storage_compatibility_mode %s allows only paxos_variant v1, which DSE runs, not %s",
                                                             mode, variant));
    }
}
