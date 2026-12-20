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

package org.apache.cassandra.db.rows;

import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.SearchIterator;
import org.apache.cassandra.utils.btree.BTreeSearchIterator;

/**
 * The class has a mutable state such as iterators and reusable fields to avoid extra allocation during cells processing,
 * so it is not safe to share between mutiple threads.
 */
@NotThreadSafe
public class SerializationHelper
{
    public final SerializationHeader header;
    private BTreeSearchIterator<ColumnMetadata, ColumnMetadata> statics = null;
    private BTreeSearchIterator<ColumnMetadata, ColumnMetadata> regulars = null;

    // reusable fields to avoid extra allocation during cells processing
    // within org.apache.cassandra.db.rows.UnfilteredSerializer.serializeRowBody and serializedRowBodySize
    int flags;
    LivenessInfo pkLiveness;

    DataOutputPlus out;
    SearchIterator<ColumnMetadata, ColumnMetadata> si;
    boolean hasComplexDeletion;
    // the header the row body is written with, which checks the deletion times of a pre-4.0 peer
    SerializationHeader rowHeader;
    int version;

    public SerializationHelper(SerializationHeader header)
    {
        this.header = header;
    }

    /**
     * Whether rows of {@code metadata} can serialize differently at the messaging versions {@code version} and
     * {@code otherVersion}: only in the form of a LIVE deletion, which only rows with two complex columns of the same
     * kind write (see {@link SerializationHeader#writeDeletionTime}).
     */
    public static boolean serializesDifferently(TableMetadata metadata, int version, int otherVersion)
    {
        return (metadata.regularColumns().complexColumnCount() > 1 || metadata.staticColumns().complexColumnCount() > 1)
               && MessagingService.Version.supportsExtendedDeletionTime(version)
                  != MessagingService.Version.supportsExtendedDeletionTime(otherVersion);
    }

    private BTreeSearchIterator<ColumnMetadata, ColumnMetadata> statics()
    {
        if (statics == null)
            statics = header.columns().statics.iterator();
        return statics;
    }

    private BTreeSearchIterator<ColumnMetadata, ColumnMetadata> regulars()
    {
        if (regulars == null)
            regulars = header.columns().regulars.iterator();
        return regulars;
    }

    public SearchIterator<ColumnMetadata, ColumnMetadata> iterator(boolean isStatic)
    {
        BTreeSearchIterator<ColumnMetadata, ColumnMetadata> iterator = isStatic ? statics() : regulars();
        iterator.rewind();
        return iterator;
    }
}
