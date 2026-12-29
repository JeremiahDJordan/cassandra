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

/**
 * A text that is not a valid JSON document, or a document that the index does not accept. The message never quotes the
 * values of the document.
 */
public class InvalidJsonException extends Exception
{
    InvalidJsonException(String message)
    {
        super(message);
    }

    /**
     * @param path the escaped path that the error is about
     */
    static InvalidJsonException at(String path, String message)
    {
        String where = path.isEmpty() ? " at the root" : " at path " + EscapedPaths.quote(path);
        return new InvalidJsonException(message + where);
    }
}
