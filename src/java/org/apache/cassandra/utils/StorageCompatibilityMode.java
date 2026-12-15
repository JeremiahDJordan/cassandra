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

    public boolean disabled()
    {
        return this == NONE;
    }

    public boolean isBefore(int major)
    {
        return this.major < major;
    }

    public void validateSstableFormat(SSTableFormat<?, ?> selectedFormat)
    {
        if (selectedFormat.name().equals(BtiFormat.NAME) && this == CASSANDRA_4)
            throw new ConfigurationException(String.format("Selected sstable format '%s' is not available when in storage compatibility mode '%s'.",
                                                           selectedFormat.name(),
                                                           this));
    }

    /**
     * Returns the messaging version to use for on-disk storage formats (commit log, hints, batch logs).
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
                return MessagingService.VERSION_40;
            case CASSANDRA_5:
                return MessagingService.VERSION_50;
            case CASSANDRA_6:
                return MessagingService.VERSION_60;
            case HCD_2:
                return MessagingService.serializationVersion(MessagingService.VERSION_DS_21);
            case UPGRADING:
            case NONE:
            default:
                return MessagingService.serializationVersion(MessagingService.current_version);
        }
    }
}
