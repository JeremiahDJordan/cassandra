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
package org.apache.cassandra.cql3.statements;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import javax.annotation.Nullable;

import com.codahale.metrics.Clock;
import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.CqlBuilder;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.exceptions.SyntaxException;

import static java.lang.String.format;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

public class PropertyDefinitions
{
    public static final String MULTIPLE_DEFINITIONS_ERROR = "Multiple definitions for property '%s'";

    private static final Pattern POSITIVE_PATTERN = Pattern.compile("(1|true|yes)");
    private static final Pattern NEGATIVE_PATTERN = Pattern.compile("(0|false|no)");
    private static final Map<String, Long> OBSOLETE_PROPERTY_LAST_LOG_TIMES = new ConcurrentHashMap<>();
    private static final long OBSOLETE_PROPERTY_LOG_INTERVAL_MS = 30_000;

    protected static final Logger logger = LoggerFactory.getLogger(PropertyDefinitions.class);

    protected final Map<String, Object> properties = new HashMap<>();
    // Wrapper around System.currentTimeMillis() to simplify unit testing.
    private final Clock clock;

    @VisibleForTesting
    PropertyDefinitions(Clock clock)
    {
        this.clock = clock;
    }

    public PropertyDefinitions()
    {
        this.clock = Clock.defaultClock();
    }

    public void addProperty(String name, Object value) throws SyntaxException
    {
        if (properties.putIfAbsent(name, value) != null)
            throw new SyntaxException(format(MULTIPLE_DEFINITIONS_ERROR, name));
    }

    public void validate(Set<String> keywords, Set<String> obsolete) throws SyntaxException
    {
        for (String name : properties.keySet())
        {
            if (keywords.contains(name))
                continue;

            if (obsolete.contains(name))
            {
                long now = clock.getTime();
                Long lastLogged = OBSOLETE_PROPERTY_LAST_LOG_TIMES.putIfAbsent(name, now);

                if (lastLogged == null || (now - lastLogged) >= OBSOLETE_PROPERTY_LOG_INTERVAL_MS)
                {
                    logger.warn("Ignoring obsolete property {}", name);
                }
            }
            else
                throw new SyntaxException(format("Unknown property '%s'", name));
        }
    }

    public Set<String> updatedProperties()
    {
        return properties.keySet();
    }

    public void removeProperty(String name)
    {
        properties.remove(name);
    }

    public boolean hasProperty(String name)
    {
        return properties.containsKey(name);
    }

    public String getString(String name) throws SyntaxException
    {
        Object val = properties.get(name);
        if (val == null)
            return null;
        if (!(val instanceof String))
            throw new SyntaxException(format("Invalid value for property '%s'. It should be a string", name));
        return (String)val;
    }

    @Nullable
    protected String getSimple(String name) throws SyntaxException
    {
        return getString(name);
    }

    @Nullable
    public Set<QualifiedName> getQualifiedNames(String name) throws SyntaxException
    {
        Object val = properties.get(name);
        if (val == null)
            return null;
        if (val instanceof Map && ((Map<?, ?>)val).isEmpty()) // to solve the ambiguity between empty map and empty set
            return Collections.emptySet();
        if (!(val instanceof Set))
            throw new SyntaxException(String.format("Invalid value for property '%s'. It should be a set of identifiers.", name));
        return (Set<QualifiedName>) val;
    }

    @Nullable
    public Map<String, String> getMap(String name) throws SyntaxException
    {
        Object val = properties.get(name);
        if (val == null)
            return null;
        if (val instanceof Set && ((Set<?>)val).isEmpty()) // to solve the ambiguity between empty map and empty set
            return Collections.emptyMap();
        if (!(val instanceof Map))
            throw new SyntaxException(format("Invalid value for property '%s'. It should be a map.", name));
        return (Map<String, String>)val;
    }

    public boolean getBoolean(String key, boolean defaultValue) throws SyntaxException
    {
        String value = getString(key);
        return value != null ? parseBoolean(key, value) : defaultValue;
    }

    public static boolean parseBoolean(String key, String value) throws SyntaxException
    {
        if (null == value)
            throw new IllegalArgumentException("value argument can't be null");

        String lowerCasedValue = toLowerCaseLocalized(value);

        if (POSITIVE_PATTERN.matcher(lowerCasedValue).matches())
            return true;
        else if (NEGATIVE_PATTERN.matcher(lowerCasedValue).matches())
            return false;

        throw new SyntaxException(format("Invalid boolean value %s for '%s'. " +
                                         "Positive values can be '1', 'true' or 'yes'. " +
                                         "Negative values can be '0', 'false' or 'no'.",
                                         value, key));
    }

    public int getInt(String key, int defaultValue) throws SyntaxException
    {
        String value = getString(key);
        return value != null ? parseInt(key, value) : defaultValue;
    }

    public static Integer toInt(String key, String value, Integer defaultValue) throws SyntaxException
    {
        return value == null ? defaultValue : Integer.valueOf(parseInt(key, value));
    }

    public static int parseInt(String key, String value) throws SyntaxException
    {
        if (null == value)
            throw new IllegalArgumentException("value argument can't be null");

        try
        {
            return Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            throw new SyntaxException(format("Invalid integer value %s for '%s'", value, key));
        }
    }

    public double getDouble(String key, double defaultValue) throws SyntaxException
    {
        String value = getString(key);
        return value != null ? parseDouble(key, value) : defaultValue;
    }

    public static double parseDouble(String key, String value) throws SyntaxException
    {
        if (null == value)
            throw new IllegalArgumentException("value argument can't be null");

        try
        {
            return Double.parseDouble(value);
        }
        catch (NumberFormatException e)
        {
            throw new SyntaxException(format("Invalid double value %s for '%s'", value, key));
        }
    }

    public Object getProperty(String name)
    {
        Object ret = properties.get(name);
        if (ret == null)
            throw new SyntaxException(String.format("Invalid value for property '%s'. It should not be null.", name));

        return ret;
    }

    /**
     * The properties as they follow {@code WITH} in CQL, without the excluded ones; {@code null} if a property has a
     * value that can't be written back.
     */
    @Nullable
    protected String toCql(Set<String> excluded)
    {
        CqlBuilder builder = new CqlBuilder();
        boolean first = true;
        for (Map.Entry<String, Object> property : new TreeMap<>(properties).entrySet())
        {
            String name = property.getKey();
            if (excluded.contains(name))
                continue;

            if (!first)
                builder.append(" AND ");
            first = false;
            builder.append(name).append(" = ");
            if (!appendValue(builder, name, property.getValue()))
                return null;
        }
        return builder.toString();
    }

    @SuppressWarnings("unchecked")
    protected boolean appendValue(CqlBuilder builder, String name, Object value)
    {
        if (value instanceof String)
            builder.appendWithSingleQuotes((String) value);
        else if (value instanceof Map)
            builder.append((Map<String, String>) value);
        else
            return false;
        return true;
    }
}
