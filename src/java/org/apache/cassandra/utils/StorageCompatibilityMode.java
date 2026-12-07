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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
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
    HCD_1(4, BigFormat.STORAGE_COMPATIBILITY_4_VERSION, BtiFormat.STORAGE_COMPATIBILITY_HCD_1_VERSION, null, null),

    /**
     * Write the sstables, system tables, commit log segments and hints DSE 6.8 reads, so that a cluster upgraded in
     * place from DSE 6.8 can go back to it as NEWS.txt describes. Use it to upgrade from DSE 6.8, then move to
     * {@link #UPGRADING} and {@link #NONE}.
     */
    DSE_6_8(4, BigFormat.STORAGE_COMPATIBILITY_DSE_VERSION, BtiFormat.STORAGE_COMPATIBILITY_DSE_VERSION, "aa", "6.8"),

    /**
     * As {@link #DSE_6_8}, for a cluster upgraded in place from DSE 6.9.
     */
    DSE_6_9(4, BigFormat.STORAGE_COMPATIBILITY_DSE_VERSION, BtiFormat.STORAGE_COMPATIBILITY_DSE_VERSION, "ca", "6.9"),

    /**
     * As {@link #DSE_6_8}, for a cluster upgraded in place from DSE 5.1: the sstables (big {@code me}), system tables,
     * commit log segments and hints DSE 5.1 reads, and messaging version {@link MessagingService#VERSION_3014} for
     * storage.
     */
    DSE_5_1(4, BigFormat.STORAGE_COMPATIBILITY_DSE_VERSION, null, null, "5.1.51"),

    /**
     * Write only what Apache Cassandra 5.0 reads, and talk to the other nodes as Apache Cassandra 5.0 does, so that
     * Apache Cassandra 5.0 nodes can share the cluster and every node can go back to Apache Cassandra 5.0: messaging
     * version {@link MessagingService#VERSION_50} for storage and internode connections, and Apache Cassandra 5.0's
     * schema tables. Use it to upgrade from Apache Cassandra 5.0, then move to {@link #UPGRADING} and {@link #NONE}.
     */
    CASSANDRA_5(5),

    /**
     * Use the storage formats of the current version, but disabling features that are not compatible with any
     * not-upgraded nodes in the cluster. Use this during rolling upgrades to a new major Cassandra version. Once all
     * nodes have been upgraded, you can set the compatibility to {@link #NONE}.
     */
    UPGRADING(Integer.MAX_VALUE - 1),

    /**
     * Don't try to be compatible with older versions. Data will be written with the most recent format, which might
     * prevent a rollback to previous Cassandra versions. Features that are not compatible with older nodes will be
     * enabled, assuming that all nodes in the cluster are in the same major version as this node.
     */
    NONE(Integer.MAX_VALUE);

    public final int major;

    /**
     * The newest big and bti sstable versions the releases of HCD_1 or a DSE mode read; no bti version in DSE_5_1, whose
     * release reads no bti sstable.
     */
    public final String newestBigVersion;
    public final String newestBtiVersion;

    /** The newest SAI version the DSE release of a DSE mode reads, which the mode writes; none in DSE_5_1. */
    public final String saiVersion;

    /** The DSE release of a DSE mode: 6.8 and 6.9 for any of their patch releases, and 5.1.51. */
    public final String dseRelease;

    StorageCompatibilityMode(int major)
    {
        this(major, null, null, null, null);
    }

    StorageCompatibilityMode(int major, String newestBigVersion, String newestBtiVersion, String saiVersion, String dseRelease)
    {
        this.major = major;
        this.newestBigVersion = newestBigVersion;
        this.newestBtiVersion = newestBtiVersion;
        this.saiVersion = saiVersion;
        this.dseRelease = dseRelease;
    }

    public static StorageCompatibilityMode current()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode();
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
     * Whether this is the mode of a cluster upgraded from DSE 6: {@link #DSE_6_8} or {@link #DSE_6_9}.
     */
    public boolean isDse()
    {
        return this == DSE_6_8 || this == DSE_6_9;
    }

    /**
     * Whether this is the mode of a cluster upgraded from DSE: {@link #DSE_5_1}, {@link #DSE_6_8} or {@link #DSE_6_9}.
     */
    public boolean isAnyDse()
    {
        return isDse() || this == DSE_5_1;
    }

    /**
     * Throws if this node runs in {@link #CASSANDRA_5} with another messaging version than
     * {@link MessagingService#VERSION_50}, which happens when {@link MessagingService} was initialized before the mode
     * was known.
     */
    public void validateMessagingVersion()
    {
        if (this == CASSANDRA_5 && MessagingService.current_version != MessagingService.VERSION_50)
            throw new IllegalStateException(String.format("Messaging version %d in storage_compatibility_mode %s, which uses %d",
                                                          MessagingService.current_version, this, MessagingService.VERSION_50));
    }

    public void validateSstableFormat(SSTableFormat<?, ?> selectedFormat)
    {
        boolean bti = selectedFormat.name().equals(BtiFormat.NAME);
        // DSE 6 writes and reads bti bb, and reads big only up to m*; DSE 5.1 reads big only
        if (bti && (this == StorageCompatibilityMode.CASSANDRA_4 || this == DSE_5_1) || !bti && isDse())
            throw new ConfigurationException(String.format("Selected sstable format '%s' is not available when in storage compatibility mode '%s'.",
                                                           selectedFormat.name(),
                                                           this));
    }

    /**
     * Returns the messaging version to use for on-disk storage formats (batch logs, Paxos state and, through
     * {@link #commitLogAndHintsMessagingVersion()}, the commit log and hints).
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
                return MessagingService.VERSION_40;
            case DSE_5_1:
                return MessagingService.VERSION_3014;
            case CASSANDRA_5:
                return MessagingService.VERSION_50;
            case UPGRADING:
            case NONE:
            default:
                return MessagingService.serializationVersion(MessagingService.current_version);
        }
    }

    /**
     * Returns the messaging version of the mutations in the commit log segments and hints files this node writes:
     * {@link #storageMessagingVersion()}, but {@link MessagingService#VERSION_3014} in the DSE modes, so that the
     * segments (commit log version 6) and hints files (version 1) are those DSE reads after the node goes back to it.
     * It is the version this node speaks to DSE nodes, so a mutation sent to them and logged is serialized once.
     *
     * @return the messaging version of the commit log and of the hints
     */
    public int commitLogAndHintsMessagingVersion()
    {
        return isAnyDse() ? MessagingService.VERSION_3014 : storageMessagingVersion();
    }
}
