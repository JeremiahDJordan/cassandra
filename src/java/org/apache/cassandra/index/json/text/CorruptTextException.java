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
import javax.annotation.Nullable;

/**
 * A segment of texts that is damaged, or that was made for other paths. It has to be built again.
 */
public class CorruptTextException extends IOException
{
    private final int source;
    @Nullable
    private final String file;

    CorruptTextException(String message, Throwable cause)
    {
        this(message, null, cause);
    }

    /**
     * @param file one of {@link TextFiles#names}
     */
    CorruptTextException(String message, @Nullable String file, Throwable cause)
    {
        super(message, cause);
        this.source = -1;
        this.file = file;
    }

    CorruptTextException(int source, Throwable cause)
    {
        super("Source " + source + " of the texts is damaged", cause);
        this.source = source;
        this.file = null;
    }

    /**
     * @return the name of the damaged file among {@link TextFiles#names}, {@code null} if it isn't known
     */
    @Nullable
    public String file()
    {
        return file;
    }

    /**
     * @return the number of the source of {@link CheckedSources} that is damaged, or -1
     */
    public int source()
    {
        return source;
    }
}
