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

import java.io.IOException;
import java.util.List;

/**
 * Sources that aren't damaged. Those whose pages aren't compared on read are validated up front, so an operation
 * that writes several segments from them makes this once.
 */
public final class CheckedSources
{
    final List<TextSource> sources;

    private CheckedSources(List<TextSource> sources)
    {
        this.sources = List.copyOf(sources);
    }

    /**
     * @param stop called while the files are read
     * @throws CorruptTextException with the number of the source if one is damaged
     */
    public static CheckedSources of(List<TextSource> sources, SearchLimit stop) throws IOException
    {
        for (int i = 0; i < sources.size(); i++)
        {
            if (sources.get(i).arePagesCompared())
                continue;
            try
            {
                sources.get(i).validate(stop);
            }
            catch (CorruptTextException e)
            {
                throw new CorruptTextException(i, e);
            }
        }
        return new CheckedSources(sources);
    }
}
