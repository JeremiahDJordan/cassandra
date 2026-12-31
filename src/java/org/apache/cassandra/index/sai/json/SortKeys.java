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

package org.apache.cassandra.index.sai.json;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.KeyColumns;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * Where some documents of a segment are in the order of the paths that queries sorted by. A document doesn't change, so this is known from its first read on.
 */
final class SortKeys
{
    /** Of a text that isn't valid JSON, which is found out here when it is too long to be parsed for the index. */
    static final byte[] NOT_VALID = new byte[0];

    /** There can be 1,000 rows with up to 256 bytes for each path. */
    private static final int MAX_PATHS = 8;

    private final Map<String, Map<Integer, byte[]>> rowsByPath = new ConcurrentHashMap<>();

    @Nullable
    byte[] get(String path, int row)
    {
        Map<Integer, byte[]> rows = rowsByPath.get(path);
        return rows == null ? null : rows.get(row);
    }

    @Nullable
    byte[] get(SortOrder order, int row, @Nullable KeyColumns keys, RowKey key)
    {
        boolean hasPath = false;
        byte[][] values = new byte[order.fields().size()][];
        for (int i = 0; i < values.length; i++)
        {
            if (keys != null && keys.isKey(i))
            {
                values[i] = keys.value(i, key);
                continue;
            }
            hasPath = true;
            values[i] = get(order.fields().get(i).path, row);
            if (values[i] == null || values[i] == NOT_VALID)
                return values[i];
            values[i] = order.fields().get(i).value(values[i]);
        }
        // A key alone does not tell us whether the document is valid.
        return hasPath ? order.join(values) : null;
    }

    void put(String path, int row, byte[] sortKey)
    {
        if (rowsByPath.size() >= MAX_PATHS && !rowsByPath.containsKey(path))
            rowsByPath.clear();
        rowsByPath.computeIfAbsent(path, p -> new ConcurrentHashMap<>()).put(row, sortKey);
    }
}
