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

package org.apache.cassandra.index.json.matcher;

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextPhrase;

/**
 * A parsed document that is cut into words when they are first asked for, and once more for each phrase. Used by one thread.
 */
public final class MatchedDocument
{
    private final ObjectValue root;
    private final TextPaths textPaths;
    private boolean isAnalyzed;
    @Nullable
    private TextDocument text;
    private int wordsOfPhrases;

    public MatchedDocument(ObjectValue root, TextPaths textPaths)
    {
        this.root = root;
        this.textPaths = textPaths;
    }

    public ObjectValue root()
    {
        return root;
    }

    /**
     * @return the words at the analyzed paths, {@code null} when there is none
     */
    @Nullable
    public TextDocument text()
    {
        if (!isAnalyzed)
        {
            text = textPaths.document(root);
            isAnalyzed = true;
        }
        return text;
    }

    public boolean hasPhrase(TextPhrase phrase)
    {
        return textPaths.hasPhrase(root, phrase, words -> wordsOfPhrases += words);
    }

    /**
     * @return the words that the texts were cut into, 0 if nothing has asked for them
     */
    public int analyzedWords()
    {
        return isAnalyzed && text != null ? text.length() : 0;
    }

    /**
     * @param words that parts of the document were cut into by themselves
     */
    void countWords(int words)
    {
        wordsOfPhrases += words;
    }

    /**
     * @return the words that the texts were cut into to look for phrases, once for each of them, and to look for words in one element of an array
     */
    public int wordsOfPhrases()
    {
        return wordsOfPhrases;
    }
}
