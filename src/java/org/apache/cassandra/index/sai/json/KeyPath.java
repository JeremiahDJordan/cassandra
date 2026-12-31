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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;

/**
 * A path of the keys that a segment has for a path of a filter. The keys know the first element of an array and any, so a condition on another element has those on any as its
 * candidates.
 */
final class KeyPath
{
    /** In the form of {@link EscapedPaths}. */
    final String path;
    /** Whether only the values at the path of the filter have these keys. */
    final boolean isExact;

    private KeyPath(String path, boolean isExact)
    {
        this.path = path;
        this.isExact = isExact;
    }

    /**
     * @return the paths that together have all values at the path of the filter, of which a step of digits can be a member or a position. None if they are more than a search
     * looks up, or if it goes through objects or arrays
     */
    static List<KeyPath> of(String path, List<String> segments)
    {
        if (segments.contains(EscapedPaths.EACH))
            return Collections.emptyList();
        boolean hasPosition = false;
        for (String segment : segments)
            hasPosition |= EscapedPaths.arrayPosition(segment) >= 0;
        if (!hasPosition)
            return Collections.singletonList(new KeyPath(path, true));

        List<List<String>> all = new ArrayList<>();
        all.add(new ArrayList<>());
        for (int i = 0; i < segments.size(); i++)
        {
            String segment = segments.get(i);
            // a document is an object
            if (i > 0 && EscapedPaths.isEither(segment))
            {
                if (2 * all.size() > SegmentCondition.MAX_MEMBERS)
                    return Collections.emptyList();
                List<List<String>> asPosition = new ArrayList<>(all.size());
                for (List<String> steps : all)
                {
                    asPosition.add(new ArrayList<>(steps));
                    steps.add(EscapedPaths.member(segment));
                }
                String position = EscapedPaths.position(EscapedPaths.arrayPosition(segment));
                asPosition.forEach(steps -> steps.add(position));
                all.addAll(asPosition);
            }
            else
                all.forEach(steps -> steps.add(segment));
        }

        List<KeyPath> paths = new ArrayList<>(all.size());
        for (List<String> steps : all)
            paths.add(ofKeys(steps));
        return paths;
    }

    private static KeyPath ofKeys(List<String> steps)
    {
        boolean isFirst = true;
        for (String step : steps)
            isFirst &= EscapedPaths.memberName(step) != null || EscapedPaths.arrayPosition(step) == 0;
        if (!isFirst)
            steps.replaceAll(step -> EscapedPaths.memberName(step) == null ? EscapedPaths.ANY : step);
        return new KeyPath(EscapedPaths.join(steps), isFirst);
    }
}
