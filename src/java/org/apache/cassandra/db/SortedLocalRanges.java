/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.db;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

/**
 * This class contains the local ranges for a given table, sorted.  At least one range is always present.
 */
public class SortedLocalRanges
{
    private static final Logger logger = LoggerFactory.getLogger(SortedLocalRanges.class);

    private final CompactionRealm realm;
    private final Epoch epoch;
    private final List<Splitter.WeightedRange> ranges;
    private final Map<Integer, List<Token>> splits;

    private volatile boolean valid;

    public SortedLocalRanges(CompactionRealm realm, Epoch epoch, List<Splitter.WeightedRange> ranges)
    {
        this.realm = realm;
        this.epoch = epoch;

        if (ranges == null)
        {
            IPartitioner partitioner = realm.getPartitioner();
            var range = new Splitter.WeightedRange(1.0,
                                                   new Range<>(partitioner.getMinimumToken(),
                                                               partitioner.getMinimumToken()));
            this.ranges = List.of(range);
        }
        else if (ranges.isEmpty())
        {
            this.ranges = ranges;
        }
        else
        {
            List<Splitter.WeightedRange> sortedRanges = new ArrayList<>(ranges.size());
            for (Splitter.WeightedRange range : ranges)
            {
                for (Range<Token> unwrapped : range.range().unwrap())
                {
                    sortedRanges.add(new Splitter.WeightedRange(range.weight(), unwrapped));
                }
            }
            assert !sortedRanges.isEmpty() : "Got empty ranges unwrapping " + ranges;
            sortedRanges.sort(Comparator.comparing(Splitter.WeightedRange::left));

            this.ranges = sortedRanges;
        }
        this.splits = new ConcurrentHashMap<>();
        this.valid = true;
    }

    /**
     * Create a set of sorted local ranges based on the current cluster metadata.
     *
     * This method should preferably only be called by {@link ColumnFamilyStore} because later on,
     * ranges may need invalidating, see {@link this#invalidate()} and so a reference must be
     * kept to ranges that are passed around, and current cfs does this.
     */
    static SortedLocalRanges create(ColumnFamilyStore cfs)
    {
        // If the table's partitioner differs from the system partitioner or the one of the cluster metadata, the
        // placement ranges will contain incompatible token types. Fall back to a full range using the table's own
        // partitioner. This can happen when CQLSSTableWriter overrides the partitioner. Tables of local keyspaces can
        // also be opened before cluster metadata is available.
        if (cfs.getPartitioner() != DatabaseDescriptor.getPartitioner()
            || ClusterMetadataService.instance() == null
            || cfs.getPartitioner() != ClusterMetadata.current().partitioner)
            return new SortedLocalRanges(cfs, Epoch.EMPTY, null);

        DiskBoundaryManager.VersionedRangesAtEndpoint versionedRanges = DiskBoundaryManager.getVersionedLocalRanges(cfs);
        RangesAtEndpoint localRanges = versionedRanges.rangesAtEndpoint;

        List<Splitter.WeightedRange> weightedRanges = new ArrayList<>(localRanges.size());
        for (Range<Token> r : localRanges.onlyFull().ranges())
            weightedRanges.add(new Splitter.WeightedRange(1.0, r));

        for (Range<Token> r : localRanges.onlyTransient().ranges())
            weightedRanges.add(new Splitter.WeightedRange(0.1, r));

        return new SortedLocalRanges(cfs, versionedRanges.epoch, weightedRanges);
    }

    @VisibleForTesting
    public static SortedLocalRanges forTesting(CompactionRealm realm, List<Splitter.WeightedRange> ranges)
    {
        return new SortedLocalRanges(realm, Epoch.EMPTY, ranges);
    }

    public static SortedLocalRanges forTestingFull(CompactionRealm realm)
    {
        return forTesting(realm, null);
    }

    /**
     * Check if the ranges are out of date. Placement changes invalidate them, see
     * {@link ColumnFamilyStore#invalidateLocalRangesAndDiskBoundaries()}.
     */
    public boolean isOutOfDate()
    {
        return !valid;
    }

    public void invalidate()
    {
        this.valid = false;
    }

    public List<Splitter.WeightedRange> getRanges()
    {
        return ranges;
    }

    public Epoch getEpoch()
    {
        return epoch;
    }

    /**
     * Split the local ranges into the given number of parts.
     *
     * @param numParts the number of parts to split into
     *
     * @return a list of positions into which the local ranges were split
     */
    public List<Token> split(int numParts)
    {
        return splits.computeIfAbsent(numParts, this::doSplit);
    }

    private List<Token> doSplit(int numParts)
    {
        Splitter splitter = realm.getPartitioner().splitter().orElse(null);

        List<Token> boundaries;
        if (splitter == null)
        {
            logger.debug("Could not split local ranges into {} parts for {}.{} (no splitter)", numParts, realm.getKeyspaceName(), realm.getTableName());
            boundaries = ranges.stream().map(Splitter.WeightedRange::right).collect(Collectors.toList());
        }
        else
        {
            logger.debug("Splitting local ranges into {} parts for {}.{}", numParts, realm.getKeyspaceName(), realm.getTableName());
            boundaries = splitter.splitOwnedRanges(numParts, ranges, Splitter.SplitType.ALWAYS_SPLIT).boundaries;
        }

        logger.debug("Boundaries for {}.{}: {} ({} splits)", realm.getKeyspaceName(), realm.getTableName(), boundaries, boundaries.size());
        return boundaries;
    }

    /**
     * Returns the intersection of this list with the given range.
     */
    public List<Splitter.WeightedRange> subrange(Range<Token> range)
    {
        return ranges.stream()
                     .map(r -> {
                         Range<Token> subRange = r.range().intersectionNonWrapping(range);
                         return subRange == null ? null : new Splitter.WeightedRange(r.weight(), subRange);
                     })
                     .filter(Objects::nonNull)
                     .collect(Collectors.toList());
    }

    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        SortedLocalRanges that = (SortedLocalRanges) o;
        if (!epoch.equals(that.epoch))
            return false;

        if (!realm.equals(that.realm))
            return false;

        return ranges.equals(that.ranges);
    }

    public int hashCode()
    {
        int result = realm.hashCode();
        result = 31 * result + epoch.hashCode();
        result = 31 * result + ranges.hashCode();
        return result;
    }

    public String toString()
    {
        return "LocalRanges{" +
               "table=" + realm.getKeyspaceName() + "." + realm.getTableName() +
               ", epoch=" + epoch +
               ", num ranges=" + ranges.size() + '}';
    }

    public CompactionRealm getRealm()
    {
        return realm;
    }
}
