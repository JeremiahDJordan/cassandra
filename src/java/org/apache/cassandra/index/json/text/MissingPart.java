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
package org.apache.cassandra.index.json.text;

/**
 * Ends a read that would wait for a part of a file, in a search that can ask for more than that first. The readers that it goes through can't be used any more.
 */
public final class MissingPart extends RuntimeException
{
    static final MissingPart INSTANCE = new MissingPart();

    private MissingPart()
    {
        super("A part of a file isn't in memory", null, false, false);
    }
}
