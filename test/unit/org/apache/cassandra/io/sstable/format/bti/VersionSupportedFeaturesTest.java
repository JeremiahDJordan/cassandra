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

package org.apache.cassandra.io.sstable.format.bti;

import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.Streams;
import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.AbstractTestVersionSupportedFeatures;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.assertj.core.api.SoftAssertions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class VersionSupportedFeaturesTest extends AbstractTestVersionSupportedFeatures
{
    @Override
    protected Version getVersion(String v)
    {
        return DatabaseDescriptor.getSSTableFormats().get(BtiFormat.NAME).getVersion(v);
    }

    /**
     * 'ab' (pre-GA DSE 6.8 "LABS") was renamed to 'ba' and has its features: every feature of 'ba' is a feature of
     * 'ab' too, and no feature 'ba' lacks.
     */
    @Test
    public void testAbIsHandledAsBa()
    {
        Version ab = getVersion("ab");
        Version ba = getVersion("ba");
        assertThat(ab.version).isEqualTo("ab");
        assertThat(ab.isLatestVersion()).isFalse();
        assertThat(ab.isCompatible()).isTrue();

        List<Pair<String, Predicate<Version>>> features = List.of(Pair.create("indicesAreEncrypted", Version::indicesAreEncrypted),
                                                                  Pair.create("metadataIsEncrypted", Version::metadataIsEncrypted),
                                                                  Pair.create("hasImprovedMinMax", Version::hasImprovedMinMax),
                                                                  Pair.create("hasLegacyMinMax", Version::hasLegacyMinMax),
                                                                  Pair.create("hasAccurateMinMax", Version::hasAccurateMinMax),
                                                                  Pair.create("hasOldBfFormat", Version::hasOldBfFormat),
                                                                  Pair.create("hasOriginatingHostId", Version::hasOriginatingHostId),
                                                                  Pair.create("hasZeroCopyMetadata", Version::hasZeroCopyMetadata),
                                                                  Pair.create("hasIncrementalNodeSyncMetadata", Version::hasIncrementalNodeSyncMetadata),
                                                                  Pair.create("hasMaxColumnValueLengths", Version::hasMaxColumnValueLengths),
                                                                  Pair.create("hasMisplacedPartitionLevelDeletionsPresenceMarker", Version::hasMisplacedPartitionLevelDeletionsPresenceMarker),
                                                                  Pair.create("hasPartitionLevelDeletionsPresenceMarker", Version::hasPartitionLevelDeletionsPresenceMarker),
                                                                  Pair.create("hasIsTransient", Version::hasIsTransient),
                                                                  Pair.create("hasTokenSpaceCoverage", Version::hasTokenSpaceCoverage),
                                                                  Pair.create("hasKeyRange", Version::hasKeyRange),
                                                                  Pair.create("hasUIntDeletionTime", Version::hasUIntDeletionTime),
                                                                  Pair.create("hasImplicitlyFrozenTuples", Version::hasImplicitlyFrozenTuples));
        SoftAssertions assertions = new SoftAssertions();
        for (Pair<String, Predicate<Version>> feature : features)
            assertions.assertThat(feature.right.test(ab)).describedAs(feature.left).isEqualTo(feature.right.test(ba));
        assertions.assertThat(ab.getByteComparableVersion()).describedAs("byteComparableVersion").isEqualTo(ba.getByteComparableVersion());
        assertions.assertThat(ab.correspondingMessagingVersion()).describedAs("correspondingMessagingVersion").isEqualTo(ba.correspondingMessagingVersion());
        assertions.assertAll();

        // in particular, 'ab' sstables of encrypted tables have encrypted indexes and metadata
        assertThat(ab.indicesAreEncrypted()).isTrue();
        assertThat(ab.metadataIsEncrypted()).isTrue();
    }

    /**
     * The version written is "cc" in storage compatibility mode HCD_1 and "da" in the others, unless
     * -Dcassandra.trie_index_format_version sets it.
     */
    @Test
    public void testLatestVersion()
    {
        String expected = CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.isPresent()
                          ? CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getString()
                          : expectedVersion(DatabaseDescriptor.getStorageCompatibilityMode());
        assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo(expected);
    }

    @Test
    public void testLatestVersionPerStorageCompatibilityMode()
    {
        Assume.assumeFalse(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.isPresent());
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode compatibilityMode : StorageCompatibilityMode.values())
            {
                DatabaseDescriptor.setStorageCompatibilityMode(compatibilityMode);
                BtiFormat format = new BtiFormat(null);
                String expected = expectedVersion(compatibilityMode);
                assertThat(format.getLatestVersion().version).describedAs(compatibilityMode.toString()).isEqualTo(expected);
                assertThat(format.getVersion(expected).isLatestVersion()).describedAs(compatibilityMode.toString()).isTrue();
                assertThat(format.getVersion("da").isCompatible()).describedAs(compatibilityMode.toString()).isTrue();
                // DSE 5.1 reads no bti sstable
                boolean noBti = compatibilityMode == StorageCompatibilityMode.DSE_5_1;
                assertThat(format.getVersion("da").isNewerThanStorageCompatibilityMode()).describedAs(compatibilityMode.toString()).isEqualTo(noBti || !expected.equals("da"));
                assertThat(format.getVersion("cc").isNewerThanStorageCompatibilityMode()).describedAs(compatibilityMode.toString()).isEqualTo(noBti || expected.equals("bb"));
                assertThat(format.getVersion("bb").isNewerThanStorageCompatibilityMode()).describedAs(compatibilityMode.toString()).isEqualTo(noBti);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    // HCD_1 and the DSE modes write the version their releases read, the other modes that of Apache Cassandra
    private static String expectedVersion(StorageCompatibilityMode mode)
    {
        if (mode == StorageCompatibilityMode.HCD_1)
            return "cc";
        return mode.isDse() ? "bb" : "da";
    }

    @Test
    public void testExplicitVersion()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try (WithProperties properties = new WithProperties())
        {
            properties.set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION, "da");
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            BtiFormat format = new BtiFormat(null);
            assertThat(format.getLatestVersion().version).isEqualTo("da");
            assertThat(format.getLatestVersion().isNewerThanStorageCompatibilityMode()).isTrue();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
            properties.set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION, "cc");
            assertThat(new BtiFormat(null).getLatestVersion().version).isEqualTo("cc");
            // the node, tools and clients write bb in the DSE modes
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThatThrownBy(() -> new BtiFormat(null)).isInstanceOf(ConfigurationException.class)
                                                         .hasMessage("-Dcassandra.trie_index_format_version=cc isn't allowed in storage_compatibility_mode DSE_6_8, " +
                                                                     "which writes bti bb, the version DSE reads");
            properties.set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION, "bb");
            assertThat(new BtiFormat(null).getLatestVersion().version).isEqualTo("bb");
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);

            for (String version : new String[]{ "ea", "db", "cd", "ab", "a", "b", "d", "aaa", "zzz", "" })
            {
                properties.set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION, version);
                assertThatThrownBy(() -> new BtiFormat(null)).describedAs(version)
                                                             .isInstanceOf(ConfigurationException.class)
                                                             .hasMessageContaining("the bti versions written are aa, ac, ad, ba, bb, ca, cb, cc, da");
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * @return the given versions, with 'ab' (which has the features of 'ba') added if they contain 'ba' and removed
     * otherwise
     */
    private static Stream<String> withAbAsBa(Stream<String> versions)
    {
        List<String> list = versions.filter(v -> !v.equals("ab")).collect(Collectors.toList());
        if (list.contains("ba"))
            list.add("ab");
        return ALL_VERSIONS.stream().filter(list::contains);
    }

    @Override
    protected Stream<String> getPendingRepairSupportedVersions()
    {
        return ALL_VERSIONS.stream();
    }

    @Override
    protected Stream<String> getPartitionLevelDeletionPresenceMarkerSupportedVersions()
    {
        return withAbAsBa(range("da", "zz"));
    }

    @Override
    protected Stream<String> getLegacyMinMaxSupportedVersions()
    {
        return withAbAsBa(range("aa", "az"));
    }

    @Override
    protected Stream<String> getImprovedMinMaxSupportedVersions()
    {
        return withAbAsBa(range("ba", "zz"));
    }

    @Override
    protected Stream<String> getKeyRangeSupportedVersions()
    {
        return withAbAsBa(range("da", "zz"));
    }

    @Override
    protected Stream<String> getOriginatingHostIdSupportedVersions()
    {
        return withAbAsBa(Streams.concat(range("ad", "az"), range("bb", "zz")));
    }

    @Override
    protected Stream<String> getAccurateMinMaxSupportedVersions()
    {
        return withAbAsBa(range("ac", "az"));
    }

    @Override
    protected Stream<String> getCommitLogLowerBoundSupportedVersions()
    {
        return ALL_VERSIONS.stream();
    }

    @Override
    protected Stream<String> getCommitLogIntervalsSupportedVersions()
    {
        return ALL_VERSIONS.stream();
    }

    @Override
    protected Stream<String> getZeroCopyMetadataSupportedVersions()
    {
        return withAbAsBa(range("ba", "bz"));
    }

    @Override
    protected Stream<String> getIncrementalNodeSyncMetadataSupportedVersions()
    {
        return withAbAsBa(range("ba", "bz"));
    }

    @Override
    protected Stream<String> getMaxColumnValueLengthsSupportedVersions()
    {
        return withAbAsBa(range("ba", "bz"));
    }

    @Override
    protected Stream<String> getIsTransientSupportedVersions()
    {
        return withAbAsBa(range("ca", "zz"));
    }

    @Override
    protected Stream<String> getMisplacedPartitionLevelDeletionsPresenceMarkerSupportedVersions()
    {
        return withAbAsBa(range("ba", "cz"));
    }

    @Override
    protected Stream<String> getTokenSpaceCoverageSupportedVersions()
    {
        return withAbAsBa(range("cb", "zz"));
    }

    @Override
    protected Stream<String> getOldBfFormatSupportedVersions()
    {
        return withAbAsBa(range("aa", "az"));
    }
}
