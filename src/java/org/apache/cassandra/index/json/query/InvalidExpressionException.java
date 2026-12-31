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

package org.apache.cassandra.index.json.query;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * A query expression that is not valid. The message never quotes the values of the expression.
 */
public class InvalidExpressionException extends Exception
{
    InvalidExpressionException(String message)
    {
        super(message);
    }

    /**
     * @param path the place in the expression that the error is about
     */
    static InvalidExpressionException at(ValuePath path, String message)
    {
        return at(path.escaped(), message);
    }

    static InvalidExpressionException at(String escapedPath, String message)
    {
        return new InvalidExpressionException(message + ", at path " + EscapedPaths.quote(escapedPath));
    }
}
