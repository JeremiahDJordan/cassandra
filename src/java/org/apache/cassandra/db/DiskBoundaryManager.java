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
package org.apache.cassandra.db;

import java.util.List;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

public class DiskBoundaryManager
{
    private static final Logger logger = LoggerFactory.getLogger(DiskBoundaryManager.class);
    private volatile DiskBoundaries diskBoundaries;

    public DiskBoundaries getDiskBoundaries(ColumnFamilyStore cfs)
    {
        return getDiskBoundaries(cfs, cfs.metadata());
    }

    public DiskBoundaries getDiskBoundaries(ColumnFamilyStore cfs, TableMetadata metadata)
    {
        if (diskBoundaries == null || diskBoundaries.isOutOfDate())
        {
            synchronized (this)
            {
                if (diskBoundaries == null || diskBoundaries.isOutOfDate())
                {
                    logger.trace("Refreshing disk boundary cache for {}.{}", cfs.getKeyspaceName(), cfs.getTableName());
                    SortedLocalRanges localRanges = cfs.getLocalRanges();

                    DiskBoundaries oldBoundaries = diskBoundaries;
                    diskBoundaries = !metadata.partitioner.splitter().isPresent()
                                     ? new DiskBoundaries(cfs, cfs.getDirectories().getWriteableLocations(), localRanges, DisallowedDirectories.getDirectoriesVersion())
                                     : getDiskBoundaryValue(cfs, localRanges, metadata.partitioner);

                    if (logger.isTraceEnabled())
                        logger.trace("Updating boundaries from {} to {} for {}.{}", oldBoundaries, diskBoundaries, cfs.getKeyspaceName(), cfs.getTableName());
                }
            }
        }
        return diskBoundaries;
    }

    public void invalidate()
    {
       if (diskBoundaries != null)
           diskBoundaries.invalidate();
    }

    static class VersionedRangesAtEndpoint
    {
        public final RangesAtEndpoint rangesAtEndpoint;
        public final Epoch epoch;

        VersionedRangesAtEndpoint(RangesAtEndpoint rangesAtEndpoint, Epoch epoch)
        {
            this.rangesAtEndpoint = rangesAtEndpoint;
            this.epoch = epoch;
        }
    }

    public static VersionedRangesAtEndpoint getVersionedLocalRanges(ColumnFamilyStore cfs)
    {
        RangesAtEndpoint localRanges;

        Epoch epoch;
        ClusterMetadata metadata;
        do
        {
            metadata = ClusterMetadata.current();
            epoch = metadata.epoch;
            localRanges = getLocalRanges(cfs, metadata);
            logger.debug("Got local ranges {} (epoch = {})", localRanges, epoch);
        }
        while (metadata != ClusterMetadata.current()); // if the metadata is different here it might have changed before we
                                                        // calculated localRanges - recalculate; before the first epoch,
                                                        // the epoch stays the same
        return new VersionedRangesAtEndpoint(localRanges, epoch);
    }

    private static DiskBoundaries getDiskBoundaryValue(ColumnFamilyStore cfs, SortedLocalRanges localRanges, IPartitioner partitioner)
    {
        int directoriesVersion;
        Directories.DataDirectory[] dirs;
        do
        {
            directoriesVersion = DisallowedDirectories.getDirectoriesVersion();
            dirs = cfs.getDirectories().getWriteableLocations();
        }
        while (directoriesVersion != DisallowedDirectories.getDirectoriesVersion()); // if directoriesVersion has changed we need to recalculate

        // an offline tool opens the tables before its cluster metadata service is set
        if (ClusterMetadataService.instance() == null || localRanges == null || localRanges.getRanges().isEmpty())
            return new DiskBoundaries(cfs, dirs, null, localRanges, directoriesVersion);

        List<Token> positions = getDiskBoundaries(localRanges.getRanges(), partitioner, dirs);
        return new DiskBoundaries(cfs, dirs, positions, localRanges, directoriesVersion);
    }

    private static RangesAtEndpoint getLocalRanges(ColumnFamilyStore cfs, ClusterMetadata metadata)
    {
        if (StorageService.instance.isBootstrapMode() && !StorageService.isReplacingSameAddress()) // When replacing same address, the node marks itself as UN locally
        {
            return metadata.localWriteRanges(cfs.keyspace.getMetadata(metadata));
        }
        else
        {
            // Reason we use the future settled metadata is that if we decommission a node, we want to stream
            // from that node to the correct location on disk, if we didn't, we would put new files in the wrong places.
            // We do this to minimize the amount of data we need to move in rebalancedisks once everything settled
            return metadata.localWriteRangesAllSettled(cfs.keyspace.getMetadata(metadata));
        }
    }

    /**
     * Returns a list of disk boundaries, the result will differ depending on whether vnodes are enabled or not.
     *
     * What is returned are upper bounds for the disks, meaning everything from partitioner.minToken up to
     * getDiskBoundaries(..).get(0) should be on the first disk, everything between 0 to 1 should be on the second disk
     * etc.
     *
     * The final entry in the returned list will always be the partitioner maximum tokens upper key bound
     */
    @VisibleForTesting
    static List<Token> getDiskBoundaries(List<Splitter.WeightedRange> weightedRanges, IPartitioner partitioner, Directories.DataDirectory[] dataDirectories)
    {
        assert partitioner.splitter().isPresent();

        Splitter splitter = partitioner.splitter().get();
        Splitter.SplitType splitType = DatabaseDescriptor.getNumTokens() > 1 ? Splitter.SplitType.PREFER_WHOLE : Splitter.SplitType.ALWAYS_SPLIT;

        List<Token> boundaries = splitter.splitOwnedRanges(dataDirectories.length, weightedRanges, splitType).boundaries;
        // ranges with fewer tokens than there are directories aren't split: they all go to the first directory
        assert boundaries.size() == dataDirectories.length || boundaries.size() == 1 : "Wrong number of boundaries for directories: " + boundaries.size();
        return boundaries;
    }
}
