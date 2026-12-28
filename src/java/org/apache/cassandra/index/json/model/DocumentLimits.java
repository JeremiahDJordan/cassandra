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

package org.apache.cassandra.index.json.model;

import java.nio.ByteBuffer;

/**
 * The limits on the documents of an index.
 */
public final class DocumentLimits
{
    /** Limits applied when validating writes. */
    public static final DocumentLimits WRITE = new DocumentLimits(4_000_000, 16, 2_000, 1_000, 1_000, 100, 10_000, 100_000);

    /** Wider limits applied when indexing stored documents that may predate the index. */
    public static final DocumentLimits INDEX = new DocumentLimits(4_000_000, 100, 2_000, 1_000, 1_000, 100, 100_000, 100_000);

    public final int maxDocumentBytes;
    public final int maxDepth;
    public final int maxProperties;
    public final int maxArrayLength;
    public final int maxPathLength;
    public final int maxNumberLength;
    public final int maxIndexedValues;
    public final int maxParsedValues;

    DocumentLimits(int maxDocumentBytes,
                   int maxDepth,
                   int maxProperties,
                   int maxArrayLength,
                   int maxPathLength,
                   int maxNumberLength,
                   int maxIndexedValues,
                   int maxParsedValues)
    {
        this.maxDocumentBytes = maxDocumentBytes;
        this.maxDepth = maxDepth;
        this.maxProperties = maxProperties;
        this.maxArrayLength = maxArrayLength;
        this.maxPathLength = maxPathLength;
        this.maxNumberLength = maxNumberLength;
        this.maxIndexedValues = maxIndexedValues;
        this.maxParsedValues = maxParsedValues;
    }

    boolean isTooLarge(ByteBuffer utf8)
    {
        return utf8.remaining() > maxDocumentBytes;
    }
}
