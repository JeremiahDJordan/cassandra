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
package org.apache.cassandra.db.tries;

import java.util.Iterator;

import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Throwables;

/// Ordered iterator of trie content.
class TrieValuesIterator<T> implements CloseableIterator<T>
{
    private final Cursor<T> cursor;
    T next;
    boolean gotNext;

    protected TrieValuesIterator(Cursor<T> cursor)
    {
        this.cursor = cursor;
        try
        {
            cursor.assertFresh();
            next = cursor.content();
            gotNext = next != null;
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, cursor);
            throw t;
        }
    }

    public boolean hasNext()
    {
        try
        {
            if (!gotNext)
            {
                next = cursor.advanceToContent(null);
                gotNext = true;
                if (next == null)
                    cursor.close();     // exhausted; a file-backed cursor holds a buffer until closed
            }

            return next != null;
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, cursor);
            throw t;
        }
    }

    /// Release the cursor of an iterator that is not run to its end, which does so itself.
    @Override
    public void close()
    {
        cursor.close();
    }

    public T next()
    {
        if (!hasNext())
            throw new IllegalStateException("next without hasNext");

        gotNext = false;
        T v = next;
        next = null;
        return v;
    }

    static class FilteredByType<T, U> implements Iterator<U>
    {
        private final Cursor<T> cursor;
        T next;
        boolean gotNext;
        Class<U> clazz;

        FilteredByType(Cursor<T> cursor, Class<U> clazz)
        {
            this.cursor = cursor;
            this.clazz = clazz;
            try
            {
                cursor.assertFresh();
                next = cursor.content();
                gotNext = next != null && clazz.isInstance(next);
            }
            catch (Throwable t)
            {
                Throwables.closeNonNullAndAddSuppressed(t, cursor);
                throw t;
            }
        }

        public boolean hasNext()
        {
            try
            {
                while (!gotNext)
                {
                    next = cursor.advanceToContent(null);
                    gotNext = next == null || clazz.isInstance(next);
                    if (next == null)
                        cursor.close();     // exhausted; a file-backed cursor holds a buffer until closed
                }

                return next != null;
            }
            catch (Throwable t)
            {
                Throwables.closeNonNullAndAddSuppressed(t, cursor);
                throw t;
            }
        }

        public U next()
        {
            if (!hasNext())
                throw new IllegalStateException("next without hasNext");

            gotNext = false;
            T v = next;
            next = null;
            return (U) v;
        }
    }
}
