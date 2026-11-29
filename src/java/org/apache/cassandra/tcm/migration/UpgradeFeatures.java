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

package org.apache.cassandra.tcm.migration;

import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Admits the requests that use features of this release that DataStax 5.0 doesn't have, where they are submitted. None
 * is available in the storage compatibility modes before 6.0, which roll back to releases without them. In
 * {@link StorageCompatibilityMode#UPGRADING} and {@link StorageCompatibilityMode#NONE}, the query features, which every
 * node of this release evaluates and stores the same whatever its mode, are available once every node of the cluster
 * runs a 6.0 messaging version (see {@link DataStaxFeatureSupport#nodesBefore60()}). The features that a node in a
 * mode before 6.0 would store in the formats of its mode, which can't hold them, wait for the cluster metadata
 * service: a node in such a mode can't run next to it.
 */
public final class UpgradeFeatures
{
    public static final String REFUSED_IN_COMPATIBILITY_MODE = "%s is not available while storage_compatibility_mode " +
                                                               "is %s: it needs UPGRADING or NONE on the coordinator " +
                                                               "and every node at a 6.0 messaging version";
    public static final String REFUSED_WITH_NODES_BEFORE_60 = "%s is not available until every node runs a 6.0 " +
                                                              "messaging version; nodes not known to run a 6.0 " +
                                                              "messaging version: %s";
    public static final String REFUSED_BEFORE_METADATA_SERVICE = "%s is not available until the cluster metadata " +
                                                                 "service is initialized";

    private static final String FUNCTION_FEATURE = "The %s function";

    /** The native functions that DataStax 5.0 doesn't have. */
    private static final Set<FunctionName> FUNCTIONS =
        ImmutableSet.of(FunctionName.nativeFunction("format_bytes"),
                        FunctionName.nativeFunction("format_time"),
                        FunctionName.nativeFunction("length"),
                        FunctionName.nativeFunction("octet_length"),
                        FunctionName.nativeFunction("transformation_kind"));

    private UpgradeFeatures()
    {
    }

    /**
     * Refuses a request with the given query feature in the storage compatibility modes before 6.0, and while a node of
     * the cluster may not run a 6.0 messaging version.
     */
    public static void checkQueryFeature(String feature)
    {
        checkQueryFeature(feature, null);
    }

    /**
     * Returns the name of the first of the given functions that DataStax 5.0 doesn't have, to check with
     * {@link #checkFunction}, or {@code null} if there is none.
     */
    @Nullable
    public static String functionFeature(Iterable<Function> functions)
    {
        for (Function function : functions)
        {
            if (FUNCTIONS.contains(function.name()))
                return function.name().name;
        }
        return null;
    }

    /**
     * Refuses a request that calls the function of the given name (see {@link #functionFeature}) while the query
     * features aren't available (see {@link #checkQueryFeature}).
     */
    public static void checkFunction(String name)
    {
        checkQueryFeature(FUNCTION_FEATURE, name);
    }

    private static void checkQueryFeature(String feature, @Nullable String name)
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.current();
        if (mode.isBefore(6))
            throw new InvalidRequestException(String.format(REFUSED_IN_COMPATIBILITY_MODE, label(feature, name), mode));

        Set<InetAddressAndPort> nodes = DataStaxFeatureSupport.nodesBefore60();
        if (!nodes.isEmpty())
            throw new InvalidRequestException(String.format(REFUSED_WITH_NODES_BEFORE_60, label(feature, name), nodes));
    }

    private static String label(String feature, @Nullable String name)
    {
        return name == null ? feature : String.format(feature, name);
    }

    /**
     * Refuses a request with the given feature, which waits for the cluster metadata service, until it is initialized.
     */
    public static void checkMetadataServiceFeature(String feature)
    {
        if (ClusterMetadataService.state() == ClusterMetadataService.State.GOSSIP)
            throw new InvalidRequestException(String.format(REFUSED_BEFORE_METADATA_SERVICE, feature));
    }
}
