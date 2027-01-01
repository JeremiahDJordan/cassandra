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
import javax.annotation.Nullable;

import com.google.common.primitives.Ints;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.exceptions.ConfigurationException;

/**
 * What a document can have. Only the coordinator of a write refuses a document that is over a limit. A node indexes each document that is stored: one over the limits of
 * {@link #INDEX} only in part, so that each search reads its row.
 */
public final class DocumentLimits
{
    /**
     * Each limit for a count can be set to this at most. A document with more isn't parsed to its end. As the index takes so many on each node, whatever its settings are, it has
     * all values of the documents that any coordinator accepts.
     */
    public static final int MOST_VALUES = 1_000_000;

    /**
     * Of the paths of all values. The index has each value with its path, so many values far down in a document take much more than the document itself.
     */
    static final int MAX_BYTES_OF_PATHS = 10_000_000;

    /** For each value to index, as the numbers of a vector or the text of a date are values of the JSON, too. */
    private static final int PARSED_FOR_ONE_VALUE = 10;
    /** Also if few values can be indexed, for the same reason. */
    private static final int LEAST_PARSED_VALUES = 100_000;

    /** For a stored document, which may be older than the index. */
    public static final DocumentLimits INDEX = new DocumentLimits(4_000_000, 100, MOST_VALUES, MOST_VALUES, 1_000, 100, MOST_VALUES, MOST_VALUES);

    public final int maxDocumentBytes;
    public final int maxDepth;
    public final int maxMembers;
    public final int maxArrayElements;
    public final int maxPathLength;
    public final int maxNumberLength;
    public final int maxIndexedValues;
    public final int maxParsedValues;

    DocumentLimits(int maxDocumentBytes,
                   int maxDepth,
                   int maxMembers,
                   int maxArrayElements,
                   int maxPathLength,
                   int maxNumberLength,
                   int maxIndexedValues,
                   int maxParsedValues)
    {
        this.maxDocumentBytes = maxDocumentBytes;
        this.maxDepth = maxDepth;
        this.maxMembers = maxMembers;
        this.maxArrayElements = maxArrayElements;
        this.maxPathLength = maxPathLength;
        this.maxNumberLength = maxNumberLength;
        this.maxIndexedValues = maxIndexedValues;
        this.maxParsedValues = maxParsedValues;
    }

    /**
     * @param maxMembers of all objects of a document together
     * @param maxArrayElements of one array
     * @param maxValues of a document
     * @throws IllegalArgumentException if one is less than 1 or more than {@link #MOST_VALUES}
     */
    public static DocumentLimits ofWrites(int maxMembers, int maxArrayElements, int maxValues)
    {
        for (int limit : new int[]{ maxMembers, maxArrayElements, maxValues })
        {
            if (!isValid(limit))
                throw new IllegalArgumentException("A limit of documents must be between 1 and " + MOST_VALUES + ": " + limit);
        }
        int maxParsedValues = (int) Math.min(MOST_VALUES, Math.max(LEAST_PARSED_VALUES, (long) PARSED_FOR_ONE_VALUE * maxValues));
        return new DocumentLimits(4_000_000, 16, maxMembers, maxArrayElements, 1_000, 100, maxValues, maxParsedValues);
    }

    public static boolean isValid(long limit)
    {
        return limit >= 1 && limit <= MOST_VALUES;
    }

    /**
     * @return the limits for a write, as the system properties of this node have them
     */
    public static DocumentLimits write()
    {
        return OfNode.LIMITS;
    }

    /**
     * @throws ConfigurationException if a system property has an invalid limit
     */
    public static DocumentLimits ofNode()
    {
        return ofWrites(ofNode(CassandraRelevantProperties.JSON_INDEX_MAX_MEMBERS),
                        ofNode(CassandraRelevantProperties.JSON_INDEX_MAX_ARRAY_ELEMENTS),
                        ofNode(CassandraRelevantProperties.JSON_INDEX_MAX_VALUES));
    }

    private static int ofNode(CassandraRelevantProperties property)
    {
        Integer limit = Ints.tryParse(property.getString());
        if (limit == null || !isValid(limit))
            throw new ConfigurationException("The system property " + property.getKey() + " must be a whole number between 1 and " + MOST_VALUES + ": " + property.getString());
        return limit;
    }

    /**
     * @return these for writes with the others that aren't {@code null}
     */
    public DocumentLimits with(@Nullable Integer maxMembers, @Nullable Integer maxArrayElements, @Nullable Integer maxValues)
    {
        if (maxMembers == null && maxArrayElements == null && maxValues == null)
            return this;
        return ofWrites(maxMembers == null ? this.maxMembers : maxMembers, maxArrayElements == null ? this.maxArrayElements : maxArrayElements, maxValues == null ? maxIndexedValues : maxValues);
    }

    boolean isTooLarge(ByteBuffer utf8)
    {
        return utf8.remaining() > maxDocumentBytes;
    }

    /** Apart, so that the check at the start of a node can report an invalid property. */
    private static final class OfNode
    {
        private static final DocumentLimits LIMITS = ofNode();
    }
}
