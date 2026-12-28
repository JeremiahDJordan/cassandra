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

package org.apache.cassandra.utils;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Keeps for which bytes of a mapped buffer the system was asked to read them, as {@code offset+length of capacity}.
 */
public class RecordingNativeLibrary extends NativeLibrary
{
    public static final List<String> advised = new ArrayList<>();

    public RecordingNativeLibrary()
    {
    }

    @Override
    public void adviseWillNeed(ByteBuffer buffer, long offset, long length, String filename)
    {
        advised.add(offset + "+" + length + " of " + buffer.capacity());
        super.adviseWillNeed(buffer, offset, length, filename);
    }
}
