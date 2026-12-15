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

package org.apache.cassandra.tcm.serialization;

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;

/**
 * Provides IVersionedSerializers for internode messages where the payload includes
 * elements of ClusterMetadata. Metadata elements are versioned seperately from
 * MessagingService and the appropriate version is not established based on the
 * peer receiving the messages, but is the lowest supported version of any member
 * of the cluster.
 *
 * NOTE: Serialization version here is used for convenience of serializing the message
 * on the outgoing path. Since receiving node may have a different view of
 * min serialization version, we _always_ have to either use a {@link VerboseMetadataSerializer}
 * (like {@link LogState}) or explicitly serialize the version (like {@link Commit}).
 */
public class MessageSerializers
{
    public static IVersionedSerializer<LogState> logStateSerializer()
    {
        Version version = Version.minCommonSerializationVersion();
        if (version == NodeVersion.CURRENT_METADATA_VERSION)
            return LogState.defaultMessageSerializer;

        return LogState.messageSerializer(version);
    }

    public static IVersionedSerializer<Commit.Result> commitResultSerializer()
    {
        Version version = Version.minCommonSerializationVersion();
        if (version == NodeVersion.CURRENT_METADATA_VERSION)
            return Commit.Result.defaultMessageSerializer;

        return Commit.Result.messageSerializer(version);
    }

    public static IVersionedSerializer<Commit> commitSerializer()
    {
        Version version = Version.minCommonSerializationVersion();
        if (version == NodeVersion.CURRENT_METADATA_VERSION)
            return Commit.defaultMessageSerializer;

        return Commit.messageSerializer(version);
    }

    public static IVersionedSerializer<CMSInitializationRequest> initRequestSerializer()
    {
        Version version = Version.minCommonSerializationVersion();
        if (version == NodeVersion.CURRENT_METADATA_VERSION)
            return CMSInitializationRequest.defaultMessageSerializer;

        return CMSInitializationRequest.messageSerializer(version);
    }
}
