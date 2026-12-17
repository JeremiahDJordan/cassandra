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
import org.apache.cassandra.net.MessagingService;

/**
 * The mode of compatibility with older Cassandra versions.
 */
public enum StorageCompatibilityMode
{
    /**
     * Write only what Apache Cassandra 4.0 reads, and talk to the other nodes as Apache Cassandra 4.0 does, so that
     * Apache Cassandra 4.0 nodes can share the cluster and every node can go back to Apache Cassandra 4.0: messaging
     * version {@link MessagingService#VERSION_40} for storage and internode connections, and big sstables with
     * sequence identifiers. Use it to upgrade from Apache Cassandra 4.0, then move to {@link #UPGRADING} and
     * {@link #NONE}.
     */
    CASSANDRA_4,

    /**
     * After {@link #CASSANDRA_4}, use the messaging version of this release, but keep the sstable format, default
     * compaction, schema and features of Apache Cassandra 4.0 while Apache Cassandra 4.0 or {@link #CASSANDRA_4} nodes,
     * or nodes of unknown version, remain in the cluster, then use the formats and features of this release. On a node
     * that hasn't run in {@link #CASSANDRA_4} it acts as {@link #NONE}. Legacy indexes on the values of a static
     * list or map always write their entries as in {@link #CASSANDRA_4}.
     */
    UPGRADING,

    /**
     * Don't try to be compatible with older versions. Data will be written with the most recent format, which might
     * prevent a rollback to previous Cassandra versions. Features that are not compatible with older nodes will be
     * enabled, assuming that all nodes in the cluster are in the same major version as this node.
     */
    NONE;

    public static StorageCompatibilityMode current()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode();
    }

    /**
     * Throws if this node runs in {@link #CASSANDRA_4} with another messaging version than
     * {@link MessagingService#VERSION_40}, which happens when {@link MessagingService} was initialized before the mode
     * was known.
     */
    public void validateMessagingVersion()
    {
        if (this == CASSANDRA_4 && MessagingService.current_version != MessagingService.VERSION_40)
            throw new IllegalStateException(String.format("Messaging version %d in storage_compatibility_mode %s, which uses %d",
                                                          MessagingService.current_version, this, MessagingService.VERSION_40));
    }
}
