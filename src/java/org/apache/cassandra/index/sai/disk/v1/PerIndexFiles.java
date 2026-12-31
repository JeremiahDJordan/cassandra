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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.Closeable;
import java.util.EnumMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.slf4j.Logger;

import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;

public class PerIndexFiles implements Closeable
{
    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(PerIndexFiles.class);

    private final Map<IndexComponentType, FileHandle> files = new EnumMap<>(IndexComponentType.class);
    private final IndexComponents.ForRead perIndexComponents;
    private final long metadataLength;
    private FileHandle metadata;

    public PerIndexFiles(IndexComponents.ForRead perIndexComponents)
    {
        this(perIndexComponents, null);
    }

    public PerIndexFiles(IndexComponents.ForRead perIndexComponents, @Nullable MetadataSource metadataSource)
    {
        this.perIndexComponents = perIndexComponents;
        this.metadataLength = metadataSource == null ? -1 : metadataSource.fileLength();
        this.files.putAll(perIndexComponents.onDiskFormat().openPerIndexFiles(perIndexComponents, metadataSource));

        logger.info("Components present for {} are {}", perIndexComponents.indexDescriptor(), files.keySet());
    }

    public IndexComponents.ForRead usedPerIndexComponents()
    {
        return perIndexComponents;
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle termsData()
    {
        return getFile(IndexComponentType.TERMS_DATA).sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle postingLists()
    {
        return getFile(IndexComponentType.POSTING_LISTS).sharedCopy();
    }

    /**
     * Returns a shared copy of the optional {@code POSTING_POSITIONS} handle, or {@code null} if absent.
     * It is the caller's responsibility to close any non-null returned file handle.
     */
    @Nullable
    public FileHandle postingPositions()
    {
        FileHandle file = files.get(IndexComponentType.POSTING_POSITIONS);
        return file == null ? null : file.sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle kdtree()
    {
        return getFile(IndexComponentType.KD_TREE).sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle kdtreePostingLists()
    {
        return getFile(IndexComponentType.KD_TREE_POSTING_LISTS).sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle vectors()
    {
        return getFile(IndexComponentType.VECTOR).sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle pq()
    {
        return getFile(IndexComponentType.PQ).sharedCopy();
    }

    /** It is the caller's responsibility to close the returned file handle. */
    public FileHandle docLengths()
    {
        return getFile(IndexComponentType.DOC_LENGTHS).sharedCopy();
    }

    /**
     * Returns the metadata file, which is only opened for the first search that needs it, as the segments have most of
     * it in memory. It is closed with the other files.
     */
    public synchronized FileHandle metadata()
    {
        if (metadata == null)
        {
            IndexComponent.ForRead component = perIndexComponents.get(perIndexComponents.metadataComponent());
            FileHandle.Builder builder = StorageProvider.instance.fileHandleBuilderFor(component).order(component.byteOrder());
            // a mapping past the end of the file would fail
            if (!builder.isMmapped())
                builder.withLengthOverride(metadataLength);
            metadata = builder.complete();
        }
        return metadata;
    }

    public FileHandle getFile(IndexComponentType indexComponentType)
    {
        FileHandle file = files.get(indexComponentType);
        if (file == null)
            throw new IllegalArgumentException(String.format(perIndexComponents.logMessage("Component %s not found for SSTable %s"),
                                                             indexComponentType,
                                                             perIndexComponents.descriptor()));

        return file;
    }

    @Override
    public synchronized void close()
    {
        FileUtils.closeQuietly(metadata);
        FileUtils.closeQuietly(files.values());
    }
}
