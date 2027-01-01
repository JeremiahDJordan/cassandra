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
package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.plan.Expression;

/**
 * Counts the rows of a segment from its dictionary, if each row has at most one term (see
 * {@link V10OnDiskFormat#EXACT_COUNT}).
 */
public interface V10CountingSearcher
{
    long count(Expression expression, QueryContext context) throws IOException;

    /**
     * Adds the look-up of the value of the given equality.
     */
    void addLookUp(Expression equality, boolean withPostings, TermsAhead ahead);

    /**
     * Returns the segment row IDs of the rows that match the expression.
     */
    PostingList postings(Expression expression, QueryContext context) throws IOException;

    /**
     * Visits each value of the segment, in order, with the rows that have it.
     */
    void visitValues(ValueVisitor visitor, QueryContext context) throws IOException;

    interface ValueVisitor
    {
        /**
         * @param postings the rows, which are closed after the visit
         */
        void visit(ByteBuffer value, PostingList postings) throws IOException;
    }
}
