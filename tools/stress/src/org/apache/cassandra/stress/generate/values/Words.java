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
package org.apache.cassandra.stress.generate.values;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.stress.generate.FasterRandom;

/** Texts made of words from a fixed vocabulary, which compress and tokenize as texts do. The size is a number of words. */
public class Words extends Generator<String>
{
    private static final int MIN_WORD_LENGTH = 3;
    private static final int MAX_WORD_LENGTH = 10;

    private final String[] vocabulary;
    private final FasterRandom random = new FasterRandom();

    public Words(String name, GeneratorConfig config)
    {
        super(UTF8Type.instance, config, name, String.class);
        vocabulary = new String[config.vocabulary];
        random.setSeed(config.vocabulary);
        for (int i = 0; i < vocabulary.length; i++)
        {
            StringBuilder word = new StringBuilder();
            int length = MIN_WORD_LENGTH + below(MAX_WORD_LENGTH - MIN_WORD_LENGTH + 1);
            for (int c = 0; c < length; c++)
                word.append((char) ('a' + below(26)));
            vocabulary[i] = word.toString();
        }
    }

    private int below(int bound)
    {
        return (int) ((random.nextLong() >>> 33) % bound);
    }

    @Override
    public String generate()
    {
        long seed = identityDistribution.next();
        sizeDistribution.setSeed(seed);
        random.setSeed(~seed);
        int size = (int) sizeDistribution.next();
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < size; i++)
        {
            if (i > 0)
                text.append(' ');
            // the lower words of the vocabulary are more frequent
            text.append(vocabulary[below(1 + below(vocabulary.length))]);
        }
        return text.toString();
    }
}
