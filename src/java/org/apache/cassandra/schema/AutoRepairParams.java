/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.schema;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import com.google.common.base.MoreObjects;
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Ints;
import org.apache.commons.lang3.StringUtils;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.repair.autorepair.AutoRepairConfig;

import static java.lang.String.format;

/**
 * AutoRepair table parameters - used to define the auto-repair configuration for a table.
 */
public final class AutoRepairParams
{
    public enum Option
    {
        FULL_ENABLED,
        INCREMENTAL_ENABLED,
        PREVIEW_REPAIRED_ENABLED,
        PRIORITY;

        @Override
        public String toString()
        {
            return name().toLowerCase(Locale.US);
        }
    }

    private final ImmutableMap<String, String> options;

    public static final Map<String, String> DEFAULT_OPTIONS = ImmutableMap.of(
    Option.FULL_ENABLED.toString(), Boolean.toString(true),
    Option.INCREMENTAL_ENABLED.toString(), Boolean.toString(true),
    Option.PREVIEW_REPAIRED_ENABLED.toString(), Boolean.toString(true),
    Option.PRIORITY.toString(), "0"
    );

    AutoRepairParams(Map<String, String> options)
    {
        this.options = ImmutableMap.copyOf(options);
    }

    public static final AutoRepairParams DEFAULT =
    new AutoRepairParams(DEFAULT_OPTIONS);

    /**
     * The options of a CREATE or ALTER statement of a table or materialized view: a key given in more than one case,
     * none of them lower case, is refused.
     */
    public static AutoRepairParams create(Map<String, String> options)
    {
        return create(options, true);
    }

    private static AutoRepairParams create(Map<String, String> options, boolean refuseKeyInSeveralCases)
    {
        Map<String, String> optionsMap = new TreeMap<>(DEFAULT_OPTIONS);
        if (options != null)
        {
            // a key in lower case takes precedence over the same key in another case, as a stored schema can have both;
            // a stored schema can also have a key in several other cases, of which the last in sort order is used
            Set<Option> givenInOtherCase = EnumSet.noneOf(Option.class);
            for (Map.Entry<String, String> entry : new TreeMap<>(options).entrySet())
            {
                Option option = Arrays.stream(Option.values())
                                      .filter(o -> o.toString().equalsIgnoreCase(entry.getKey()))
                                      .findFirst()
                                      .orElseThrow(() -> new ConfigurationException(format("Unknown property '%s'", entry.getKey())));
                if (entry.getKey().equals(option.toString()))
                    optionsMap.put(option.toString(), entry.getValue());
                else if (!options.containsKey(option.toString()))
                {
                    if (!givenInOtherCase.add(option) && refuseKeyInSeveralCases)
                        throw new ConfigurationException(format("Property '%s' is given more than once", option));
                    optionsMap.put(option.toString(), entry.getValue());
                }
            }
        }
        return new AutoRepairParams(optionsMap);
    }

    public boolean repairEnabled(AutoRepairConfig.RepairType type)
    {
        String option = type.toString().toLowerCase(Locale.US) + "_enabled";
        String enabled = options.getOrDefault(option, DEFAULT_OPTIONS.get(option));
        return Boolean.parseBoolean(enabled);
    }

    public int priority()
    {
        String priority = options.getOrDefault(Option.PRIORITY.toString(), DEFAULT_OPTIONS.get(Option.PRIORITY.toString()));
        return Integer.parseInt(priority);
    }

    public void validate()
    {
        for (Option option : Option.values())
        {
            if (!options.containsKey(option.toString().toLowerCase()))
            {
                throw new ConfigurationException(format("Missing repair sub-option '%s'", option));
            }
        }
        if (options.get(Option.FULL_ENABLED.toString().toLowerCase()) != null && !isValidBoolean(options.get(Option.FULL_ENABLED.toString().toLowerCase())))
        {
            throw new ConfigurationException(format("Invalid value %s for '%s' repair sub-option - must be a boolean",
                                                    options.get(Option.FULL_ENABLED.toString().toLowerCase()),
                                                    Option.FULL_ENABLED));
        }
        if (options.get(Option.INCREMENTAL_ENABLED.toString().toLowerCase()) != null && !isValidBoolean(options.get(Option.INCREMENTAL_ENABLED.toString().toLowerCase())))
        {
            throw new ConfigurationException(format("Invalid value %s for '%s' repair sub-option - must be a boolean",
                                                    options.get(Option.INCREMENTAL_ENABLED.toString().toLowerCase()),
                                                    Option.INCREMENTAL_ENABLED));
        }
        if (options.get(Option.PREVIEW_REPAIRED_ENABLED.toString().toLowerCase()) != null && !isValidBoolean(options.get(Option.PREVIEW_REPAIRED_ENABLED.toString().toLowerCase())))
        {
            throw new ConfigurationException(format("Invalid value %s for '%s' repair sub-option - must be a boolean",
                                                    options.get(Option.PREVIEW_REPAIRED_ENABLED.toString().toLowerCase()),
                                                    Option.PREVIEW_REPAIRED_ENABLED));
        }
        if (options.get(Option.PRIORITY.toString().toLowerCase()) != null && !isValidInt(options.get(Option.PRIORITY.toString().toLowerCase())))
        {
            throw new ConfigurationException(format("Invalid value %s for '%s' repair sub-option - must be an integer",
                                                    options.get(Option.PRIORITY.toString().toLowerCase()),
                                                    Option.PRIORITY));
        }
    }

    public static boolean isValidBoolean(String value)
    {
        return StringUtils.equalsIgnoreCase(value, "true") || StringUtils.equalsIgnoreCase(value, "false");
    }

    public static boolean isValidInt(String value)
    {
        return StringUtils.isNumeric(value) && Ints.tryParse(value) != null;
    }

    public Map<String, String> options()
    {
        return options;
    }

    /**
     * The options of a stored schema, which a node with another default locale can have written with a key in
     * several cases.
     */
    public static AutoRepairParams fromMap(Map<String, String> map)
    {
        return create(map, false);
    }

    public Map<String, String> asMap()
    {
        return options;
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("options", options)
                          .toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof AutoRepairParams))
            return false;

        AutoRepairParams cp = (AutoRepairParams) o;

        return options.equals(cp.options);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(options);
    }
}
