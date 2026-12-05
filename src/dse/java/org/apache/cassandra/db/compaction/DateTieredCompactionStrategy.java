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

package org.apache.cassandra.db.compaction;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.exceptions.ConfigurationException;

import static org.apache.cassandra.db.compaction.TimeWindowCompactionStrategyOptions.COMPACTION_WINDOW_SIZE_KEY;
import static org.apache.cassandra.db.compaction.TimeWindowCompactionStrategyOptions.COMPACTION_WINDOW_UNIT_KEY;

/**
 * DSE's DateTieredCompactionStrategy, for the tables DSE 6.8 and 6.9 created with it. This release compacts such a
 * table as {@link TimeWindowCompactionStrategy} with windows of
 * {@code max_window_size_seconds}. {@code base_time_seconds} and {@code max_sstable_age_days} are accepted and have no
 * effect. The table's options stay as DSE stored them.
 */
public class DateTieredCompactionStrategy extends TimeWindowCompactionStrategy
{
    static final String BASE_TIME_KEY = "base_time_seconds";
    static final String MAX_SSTABLE_AGE_KEY = "max_sstable_age_days";
    static final String MAX_WINDOW_SIZE_KEY = "max_window_size_seconds";
    private static final long DEFAULT_MAX_WINDOW_SIZE_SECONDS = TimeUnit.DAYS.toSeconds(1);

    public DateTieredCompactionStrategy(CompactionStrategyFactory factory, Map<String, String> options)
    {
        super(factory, options, new TimeWindowCompactionStrategyOptions(asTimeWindowOptions(options)));
    }

    /**
     * The options of the {@link TimeWindowCompactionStrategy} a DateTieredCompactionStrategy table runs with: a window of
     * {@code max_window_size_seconds}, in days, hours or minutes (rounded up), and the options both strategies have.
     */
    @VisibleForTesting
    static Map<String, String> asTimeWindowOptions(Map<String, String> options)
    {
        Map<String, String> twcsOptions = new HashMap<>(options);
        twcsOptions.remove(BASE_TIME_KEY);
        twcsOptions.remove(MAX_SSTABLE_AGE_KEY);
        String maxWindowSize = twcsOptions.remove(MAX_WINDOW_SIZE_KEY);
        long seconds = maxWindowSize == null ? DEFAULT_MAX_WINDOW_SIZE_SECONDS : Long.parseLong(maxWindowSize);
        TimeUnit unit;
        long size;
        if (seconds % TimeUnit.DAYS.toSeconds(1) == 0)
        {
            unit = TimeUnit.DAYS;
            size = TimeUnit.SECONDS.toDays(seconds);
        }
        else if (seconds % TimeUnit.HOURS.toSeconds(1) == 0)
        {
            unit = TimeUnit.HOURS;
            size = TimeUnit.SECONDS.toHours(seconds);
        }
        else
        {
            unit = TimeUnit.MINUTES;
            size = seconds / 60 + (seconds % 60 == 0 ? 0 : 1);
        }
        twcsOptions.put(COMPACTION_WINDOW_UNIT_KEY, unit.name());
        twcsOptions.put(COMPACTION_WINDOW_SIZE_KEY, Long.toString(size));
        return twcsOptions;
    }

    public static Map<String, String> validateOptions(Map<String, String> options) throws ConfigurationException
    {
        long baseTime = parseLong(options, BASE_TIME_KEY, 60);
        if (baseTime <= 0)
            throw new ConfigurationException(String.format("%s must be greater than 0, but was %d", BASE_TIME_KEY, baseTime));
        String maxSSTableAge = options.get(MAX_SSTABLE_AGE_KEY);
        try
        {
            if (maxSSTableAge != null && Double.parseDouble(maxSSTableAge) < 0)
                throw new ConfigurationException(String.format("%s must be non-negative: %s", MAX_SSTABLE_AGE_KEY, maxSSTableAge));
        }
        catch (NumberFormatException e)
        {
            throw new ConfigurationException(String.format("%s is not a parsable number for %s", maxSSTableAge, MAX_SSTABLE_AGE_KEY), e);
        }
        long maxWindowSize = parseLong(options, MAX_WINDOW_SIZE_KEY, DEFAULT_MAX_WINDOW_SIZE_SECONDS);
        if (maxWindowSize <= 0 || Long.parseLong(asTimeWindowOptions(options).get(COMPACTION_WINDOW_SIZE_KEY)) > Integer.MAX_VALUE)
            throw new ConfigurationException(String.format("%s %d can't be a TimeWindowCompactionStrategy window, which this release compacts %s with",
                                                           MAX_WINDOW_SIZE_KEY, maxWindowSize, DateTieredCompactionStrategy.class.getSimpleName()));

        Map<String, String> uncheckedOptions = TimeWindowCompactionStrategy.validateOptions(asTimeWindowOptions(options));
        // the window comes from max_window_size_seconds
        for (String key : new String[]{ COMPACTION_WINDOW_UNIT_KEY, COMPACTION_WINDOW_SIZE_KEY })
        {
            if (options.containsKey(key))
                uncheckedOptions.put(key, options.get(key));
        }
        return uncheckedOptions;
    }

    private static long parseLong(Map<String, String> options, String key, long defaultValue)
    {
        String value = options.get(key);
        try
        {
            return value == null ? defaultValue : Long.parseLong(value);
        }
        catch (NumberFormatException e)
        {
            throw new ConfigurationException(String.format("%s is not a parsable int (base10) for %s", value, key), e);
        }
    }

    @Override
    public String toString()
    {
        return String.format("DateTieredCompactionStrategy[%s/%s]",
                             realm.getMinimumCompactionThreshold(),
                             realm.getMaximumCompactionThreshold());
    }
}
