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

package org.apache.cassandra.service.reads.trie;

/// Deletion summary mode carried in [TrieReadResponse] and [TrieReadResponse.TrieDigestResponse].
public enum TrieSummaryMode
{
    SUMMARIZED((byte) 0),
    EXACT((byte) 1);

    public final byte code;

    TrieSummaryMode(byte code)
    {
        this.code = code;
    }

    public static TrieSummaryMode fromCode(byte code)
    {
        switch (code)
        {
            case 0:
                return SUMMARIZED;
            case 1:
                return EXACT;
            default:
                throw new IllegalArgumentException("Unknown TrieSummaryMode code: " + code);
        }
    }
}
