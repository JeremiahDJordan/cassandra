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

package org.apache.cassandra.utils;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.MessagingService;

/**
 * The mode of compatibility with older Cassandra versions.
 */
public enum StorageCompatibilityMode
{
    /**
     * Stay compatible with Cassandra 4.x, opting out from any new features that will prevent a rollback to 4.x.
     * At the moment, this means:
     *  - Deletion times will be limited to 2038, instead of the year 2106 limit introduced by 5.0.
     *  - system_schema.functions and system_schema.aggregates have no deterministic and monotonic columns.
     */
    CASSANDRA_4(4),

    /**
     * Same major version as {@link #CASSANDRA_4}, but with additional CC_4-specific behaviors:
     * <ul>
     *   <li>Schema storage: The memtable column in system_schema.tables and system_schema.views is stored
     *       as {@code frozen<map<text, text>>} (CC4 format) instead of {@code text} (CC5 format).
     *       This ensures safe downgrades to CC4.</li>
     *   <li>SSTable format: Allows BTI format in {@link #validateSstableFormat}.</li>
     *   <li>SSTable versions: Reads the versions newer than those its releases read, such as those written in
     *       {@link #UPGRADING} or {@link #NONE}, and warns that a downgrade isn't possible while they exist.</li>
     * </ul>
     */
    HCD_1(4),

    /** As {@link #HCD_1}, for a node upgraded in place from DSE 6.8: SAI indexes in DSE 6.8's version {@code aa}. */
    DSE_6_8(4),

    /** As {@link #HCD_1}, for a node upgraded in place from DSE 6.9: SAI indexes in DSE 6.9's version {@code ca}. */
    DSE_6_9(4),

    /** As {@link #HCD_1}, for a node upgraded in place from DSE 5.1: sstables, compressors, hints DSE 5.1 reads. */
    DSE_5_1(4),

    /**
     * Similar to CASSANDRA_4.
     * The new features in 6.0 are
     * - ZSTD dictionary-based compression, which is refused in this mode and the others before 6.0.
     * Commit log, hints and batchlog are written at the Cassandra 5.0 messaging version, and the system_schema tables
     * have the Cassandra 5.0 columns, without fast_path and with auto_repair only if
     * {@link org.apache.cassandra.config.CassandraRelevantProperties#AUTOREPAIR_ENABLE} is set.
     * BTI sstables are written as da, the version Cassandra 5.0 writes.
     * New SAI components are written in Apache Cassandra 5.0's aa format.
     * A node advertises messaging version 13 even to other nodes of this release. Reads use row pages and
     * non-strict replica filtering regardless of the configured preference.
     */
    CASSANDRA_5(5),

    /**
     * Same major version as {@link #CASSANDRA_5}, but stays compatible with the DataStax 5.0 line (HCD 2), as
     * {@link #HCD_1} does with the DataStax 4.0 line:
     * <ul>
     *   <li>Commit log, hints and batchlog: written at the DataStax 5.0 messaging version.</li>
     *   <li>Schema storage: system_schema tables have the DataStax 5.0 columns, without fast_path and with
     *       auto_repair only if {@link org.apache.cassandra.config.CassandraRelevantProperties#AUTOREPAIR_ENABLE} is
     *       set; without it the auto_repair table option is refused.</li>
     *   <li>SSTable format: Allows BTI format in {@link #validateSstableFormat}.</li>
     * </ul>
     */
    HCD_2(5),

    /**
     * Join an initialized Apache Cassandra 6.0 cluster, writing its metadata, messages and on-disk formats.
     * The cluster continues to use the same metadata service throughout the upgrade.
     */
    CASSANDRA_6(6),

    /**
     * Use the storage formats of the current version, but disabling features that are not compatible with any
     * not-upgraded nodes in the cluster. Use this during rolling upgrades to a new major Cassandra version. Once all
     * nodes have been upgraded, you can set the compatibility to {@link #NONE}.
     */
    UPGRADING(Integer.MAX_VALUE - 1),

    /**
     * Don't try to be compatible with older versions. Data will be written with the most recent format, which might
     * prevent a rollback to previous Cassandra versions. As in {@link #UPGRADING}, the features that need the other
     * nodes on this version wait until they are; the features that need the cluster metadata service wait until it is
     * initialized, which only this mode can do.
     */
    NONE(Integer.MAX_VALUE);

    public final int major;

    StorageCompatibilityMode(int major)
    {
        this.major = major;
    }

    /**
     * The mode this process runs in: the node's or tool's, {@code NONE} for clients. It decides the runtime behaviour
     * (messaging, gossip, CQL features) and what only the node writes (commit log, hints, batches); what tools and
     * clients write too, the expiration limit included, follows {@link #onDisk()}.
     */
    public static StorageCompatibilityMode current()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode();
    }

    /** Whether a negated collection or map entry restriction needs a live collection or entry (CASSANDRA-18584). */
    public boolean threeValuedNegations()
    {
        return !isBefore(6);
    }

    /** The modes that write Apache BIG or BTI files with Apache SAI components for direct rollback. */
    public boolean writesApacheSSTables()
    {
        return this == CASSANDRA_5 || this == CASSANDRA_6;
    }

    /**
     * The mode that governs what this process writes on disk (sstable and SAI versions, deletion time limits, the
     * definitions of the system tables): {@link #current()} for the node, the configured one for a tool or client, so
     * that they write what the node writes.
     *
     * @see DatabaseDescriptor#getOnDiskStorageCompatibilityMode()
     */
    public static StorageCompatibilityMode onDisk()
    {
        return DatabaseDescriptor.getOnDiskStorageCompatibilityMode();
    }

    public boolean disabled()
    {
        return this == NONE;
    }

    public boolean isBefore(int major)
    {
        return this.major < major;
    }

    /**
     * Whether this is the mode of a node upgraded in place from DSE 6: {@link #DSE_6_8} or {@link #DSE_6_9}. The node
     * keeps what it writes readable by DSE 6 (trie sstables at version {@code bb} with numeric generations), requires
     * {@code paxos_variant: v1} and speaks the pre-4.0 dialect with DSE 6 peers; tools run in the mode too but accept
     * any {@code paxos_variant}, and clients run with the mode {@code NONE} and inherit the on-disk half only.
     */
    public boolean isDse6()
    {
        return this == DSE_6_8 || this == DSE_6_9;
    }

    /** Whether this is the mode of a node upgraded in place from DSE 5.1: {@link #DSE_5_1}. */
    public boolean isDse51()
    {
        return this == DSE_5_1;
    }

    /** Whether this is the mode of a node upgraded in place from DSE: {@link #isDse6()} or {@link #isDse51()}. */
    public boolean isDse()
    {
        return isDse6() || isDse51();
    }

    /**
     * Whether this release runs in this DSE mode ({@link #isDse()}) and with DSE peers: not yet, a DSE cluster upgrades
     * to HCD 2.0 (DataStax 5.0) first, and from there to this release in {@link #HCD_2}; tests run the DSE modes with
     * {@link CassandraRelevantProperties#TEST_DSE_MODES_ENABLED}.
     */
    public boolean dseSupported()
    {
        return CassandraRelevantProperties.TEST_DSE_MODES_ENABLED.getBoolean();
    }

    /** Whether this release runs in the mode: every mode but the DSE ones, see {@link #dseSupported()}. */
    public boolean isSupported()
    {
        return !isDse() || dseSupported();
    }

    /** Why a node refuses to start in the mode, which {@link #isSupported()} refuses. */
    public String unsupportedReason()
    {
        return String.format("storage_compatibility_mode %s is not supported by this release: DSE clusters upgrade to HCD 2.0 " +
                             "(DataStax 5.0) first, and from there to this release in storage_compatibility_mode %s", this, HCD_2);
    }

    /**
     * Whether the memtable option is stored in system_schema as the {@code frozen<map<text, text>>} of HCD 1.x: in the
     * modes before 5.0 but CASSANDRA_4, which stores it as text as Cassandra 4.1 does.
     */
    public boolean storesMemtableAsMap()
    {
        return isBefore(5) && this != CASSANDRA_4;
    }

    public void validateSstableFormat(SSTableFormat<?, ?> selectedFormat)
    {
        if (selectedFormat.name().equals(BtiFormat.NAME) && this == CASSANDRA_4)
            throw new ConfigurationException(String.format("Selected sstable format '%s' is not available when in storage compatibility mode '%s'.",
                                                           selectedFormat.name(),
                                                           this));
    }

    /**
     * Returns the messaging version of the on-disk storage formats ({@link #commitLogMessagingVersion()} and
     * {@code HintsDescriptor} decide those of the commit log and the hints; batches and Paxos rows keep this one).
     * When a compatibility mode is set (e.g., HCD_1), this ensures that on-disk formats are written
     * in a way that older versions can read.
     *
     * @return the messaging version appropriate for storage serialization
     */
    public int storageMessagingVersion()
    {
        switch (this)
        {
            case CASSANDRA_4:
            case HCD_1:
            case DSE_6_8:
            case DSE_6_9:
            case DSE_5_1:
                return MessagingService.VERSION_40;
            case CASSANDRA_5:
                return MessagingService.VERSION_50;
            case CASSANDRA_6:
                return MessagingService.VERSION_60;
            case HCD_2:
                return MessagingService.serializationVersion(MessagingService.VERSION_DS_22);
            case UPGRADING:
            case NONE:
            default:
                return MessagingService.serializationVersion(MessagingService.current_version);
        }
    }

    /**
     * The messaging version of the mutations of the commit log segments this node writes:
     * {@link #storageMessagingVersion()}, but {@link MessagingService#VERSION_3014} in the DSE 6 mode, so that the
     * segments are of commit log version 6, which DSE 6 replays after a rollback. That codec refuses a local deletion
     * or expiration time past 2038: such a mutation fails in {@code CommitLog.add}, before any memtable takes it (the
     * coordinator caps or refuses such a TTL, so only an internal write can carry one).
     */
    public int commitLogMessagingVersion()
    {
        return isDse6() ? MessagingService.VERSION_3014 : storageMessagingVersion();
    }
}
