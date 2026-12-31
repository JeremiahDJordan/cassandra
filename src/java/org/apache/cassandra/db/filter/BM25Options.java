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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.commons.lang3.StringUtils;

/** Matching and multi-column scoring options for BM25 queries. */
public final class BM25Options
{
    public enum Type
    {
        BEST_FIELDS_PER_WORD("best_fields_per_word"),
        BEST_FIELDS("best_fields"),
        MOST_FIELDS("most_fields"),
        CROSS_FIELDS("cross_fields");

        public final String cqlName;

        Type(String cqlName)
        {
            this.cqlName = cqlName;
        }

        public static Type fromCql(String value)
        {
            if (value != null)
            {
                for (Type t : values())
                {
                    if (t.cqlName.equalsIgnoreCase(value))
                        return t;
                }
            }
            throw new InvalidRequestException("bm25_options type must be best_fields_per_word, best_fields, most_fields, or cross_fields");
        }
    }

    public static final int DEFAULT_PREFIX_LENGTH = 0;
    public static final int MAX_PREFIX_LENGTH = TextQuery.MAX_PREFIX_LENGTH;
    public static final int MAX_FUZZY_EXPANSIONS = TextQuery.MAX_EXPANSIONS_OF_FUZZY;
    public static final int MAX_PREFIX_EXPANSIONS = TextQuery.MAX_EXPANSIONS;
    public static final BM25Options NONE = new BM25Options(0, Type.BEST_FIELDS_PER_WORD, false, 0.0f, false, false, 0, false, DEFAULT_PREFIX_LENGTH, false, null, false, false);

    private static final int EXT_TYPE_MASK = 0x07;
    private static final int EXT_HAS_TIE_BREAKER_FLAG = 0x08;
    private static final int EXT_HAS_FUZZINESS_FLAG = 0x10;
    private static final int EXT_PREFIX_FLAG = 0x20;
    private static final int EXT_HAS_MAX_EXPANSIONS_FLAG = 0x40;
    private static final int EXT_RESERVED_FLAG = 0x80;

    private static final int FUZZY_CODE_AUTO = 0;
    private static final int FUZZY_CODE_1 = 1;
    private static final int FUZZY_CODE_2 = 2;

    private static final String OPERATOR = "operator";
    private static final String MINIMUM = "minimum_should_match";
    private static final String TYPE = "type";
    private static final String TIE_BREAKER = "tie_breaker";
    private static final String FUZZINESS = "fuzziness";
    private static final String PREFIX_LENGTH = "prefix_length";
    private static final String MAX_EXPANSIONS = "max_expansions";
    private static final String PREFIX = "prefix";
    private static final String FUZZY_AUTO = "AUTO";

    // Float.parseFloat also takes surrounding whitespace, a leading '+', type suffixes and hexadecimal floats.
    private static final Pattern DECIMAL = Pattern.compile("-?(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?");

    private static final String INVALID_MINIMUM = "minimum_should_match must be a positive integer or a percentage from 1% to 100%";
    private static final String INVALID_TIE_BREAKER = "bm25_options tie_breaker must be a number between 0.0 and 1.0";
    private static final String INVALID_FUZZINESS = "bm25_options fuzziness must be AUTO, 0, 1, or 2";
    private static final String INVALID_PREFIX_LENGTH = "bm25_options prefix_length must be an integer from 0 to " + MAX_PREFIX_LENGTH;
    private static final String INVALID_FUZZY_MAX_EXPANSIONS = "bm25_options max_expansions must be an integer from 1 to " + MAX_FUZZY_EXPANSIONS;
    private static final String INVALID_PREFIX_MAX_EXPANSIONS = "bm25_options max_expansions must be an integer from 1 to " + MAX_PREFIX_EXPANSIONS;

    // Zero denotes AND. Negative values encode percentages so replicas can apply them after analysis.
    private final int minimum;
    private final Type type;
    private final boolean explicitType;
    private final float tieBreaker;
    private final boolean explicitTieBreaker;
    private final boolean fuzzyAuto;
    private final int fuzzinessEdits;
    private final boolean explicitFuzziness;
    private final int prefixLength;
    private final boolean explicitPrefixLength;
    @Nullable
    private final Integer maxExpansions;
    private final boolean prefix;
    private final boolean explicitPrefix;

    private BM25Options(int minimum,
                        Type type,
                        boolean explicitType,
                        float tieBreaker,
                        boolean explicitTieBreaker,
                        boolean fuzzyAuto,
                        int fuzzinessEdits,
                        boolean explicitFuzziness,
                        int prefixLength,
                        boolean explicitPrefixLength,
                        @Nullable Integer maxExpansions,
                        boolean prefix,
                        boolean explicitPrefix)
    {
        this.minimum = minimum;
        this.type = type;
        this.explicitType = explicitType;
        this.tieBreaker = tieBreaker;
        this.explicitTieBreaker = explicitTieBreaker;
        this.fuzzyAuto = fuzzyAuto;
        this.fuzzinessEdits = fuzzinessEdits;
        this.explicitFuzziness = explicitFuzziness;
        this.prefixLength = prefixLength;
        this.explicitPrefixLength = explicitPrefixLength;
        this.maxExpansions = maxExpansions;
        this.prefix = prefix;
        this.explicitPrefix = explicitPrefix;
    }

    public static BM25Options fromMap(Map<String, String> options)
    {
        for (String key : options.keySet())
        {
            if (!isKnownKey(key))
                throw new InvalidRequestException("Unknown bm25_options key '" + key + "'");
        }

        String typeValue = options.get(TYPE);
        boolean explicitType = typeValue != null;
        Type type = explicitType ? Type.fromCql(typeValue) : Type.BEST_FIELDS_PER_WORD;

        String tieBreakerValue = options.get(TIE_BREAKER);
        boolean explicitTieBreaker = tieBreakerValue != null;
        float tieBreaker = 0.0f;
        if (explicitTieBreaker)
        {
            tieBreaker = parseTieBreaker(tieBreakerValue);
            // The tie_breaker takes the place of the 1 by which most_fields counts the other columns, as in OpenSearch.
            if (type == Type.MOST_FIELDS)
                type = Type.BEST_FIELDS;
        }

        String operator = options.get(OPERATOR);
        if (operator != null && !"AND".equalsIgnoreCase(operator) && !"OR".equalsIgnoreCase(operator))
            throw new InvalidRequestException("bm25_options operator must be AND or OR");

        int minimum;
        String minValue = options.get(MINIMUM);
        if (minValue == null)
        {
            minimum = "OR".equalsIgnoreCase(operator) ? 1 : 0;
        }
        else
        {
            if ("AND".equalsIgnoreCase(operator))
                throw new InvalidRequestException("Cannot combine minimum_should_match with operator AND");
            minimum = parseMinimum(minValue);
        }

        boolean fuzzyAuto = false;
        int fuzzinessEdits = 0;
        String fuzzinessValue = options.get(FUZZINESS);
        boolean explicitFuzziness = fuzzinessValue != null;
        if (explicitFuzziness)
        {
            if (FUZZY_AUTO.equalsIgnoreCase(fuzzinessValue))
            {
                fuzzyAuto = true;
                fuzzinessEdits = 2;
            }
            else if ("0".equals(fuzzinessValue))
            {
                fuzzinessEdits = 0;
            }
            else if ("1".equals(fuzzinessValue))
            {
                fuzzinessEdits = 1;
            }
            else if ("2".equals(fuzzinessValue))
            {
                fuzzinessEdits = 2;
            }
            else
            {
                throw new InvalidRequestException(INVALID_FUZZINESS);
            }
        }
        boolean hasFuzziness = fuzzyAuto || fuzzinessEdits > 0;

        String prefixLengthValue = options.get(PREFIX_LENGTH);
        boolean explicitPrefixLength = prefixLengthValue != null;
        int prefixLength = DEFAULT_PREFIX_LENGTH;
        if (explicitPrefixLength)
        {
            if (!hasFuzziness)
                throw new InvalidRequestException("bm25_options prefix_length requires a non-zero fuzziness");
            prefixLength = parseNonNegativeInt(prefixLengthValue, INVALID_PREFIX_LENGTH);
            if (prefixLength > MAX_PREFIX_LENGTH)
                throw new InvalidRequestException(INVALID_PREFIX_LENGTH);
        }

        boolean prefix = false;
        String prefixValue = options.get(PREFIX);
        boolean explicitPrefix = prefixValue != null;
        if (explicitPrefix)
        {
            if ("true".equalsIgnoreCase(prefixValue))
                prefix = true;
            else if (!"false".equalsIgnoreCase(prefixValue))
                throw new InvalidRequestException("bm25_options prefix must be true or false");
        }

        Integer maxExpansions = null;
        String maxExpansionsValue = options.get(MAX_EXPANSIONS);
        if (maxExpansionsValue != null)
        {
            if (!hasFuzziness && !prefix)
                throw new InvalidRequestException("bm25_options max_expansions requires fuzziness or prefix");
            int maxAllowed = prefix ? MAX_PREFIX_EXPANSIONS : MAX_FUZZY_EXPANSIONS;
            String errorMessage = prefix ? INVALID_PREFIX_MAX_EXPANSIONS : INVALID_FUZZY_MAX_EXPANSIONS;
            int parsed = parseNonNegativeInt(maxExpansionsValue, errorMessage);
            if (parsed < 1 || parsed > maxAllowed)
                throw new InvalidRequestException(errorMessage);
            maxExpansions = Integer.valueOf(parsed);
        }

        if (minimum == 0 && !explicitType && !explicitTieBreaker && !explicitFuzziness && !explicitPrefix)
            return NONE;

        return new BM25Options(minimum,
                               type,
                               explicitType,
                               tieBreaker,
                               explicitTieBreaker,
                               fuzzyAuto,
                               fuzzinessEdits,
                               explicitFuzziness,
                               prefixLength,
                               explicitPrefixLength,
                               maxExpansions,
                               prefix,
                               explicitPrefix);
    }

    /**
     * Refuses multi-column-only options on single-column BM25 ordering, even when set to their default values.
     */
    public void validateForColumns(boolean isMultiColumn)
    {
        if (isMultiColumn)
            return;
        if (explicitType)
            throw new InvalidRequestException("bm25_options type is only supported for multi-column BM25 ordering");
        if (explicitTieBreaker)
            throw new InvalidRequestException("bm25_options tie_breaker is only supported for multi-column BM25 ordering");
    }

    private static boolean isKnownKey(String key)
    {
        return OPERATOR.equals(key)
               || MINIMUM.equals(key)
               || TYPE.equals(key)
               || TIE_BREAKER.equals(key)
               || FUZZINESS.equals(key)
               || PREFIX_LENGTH.equals(key)
               || MAX_EXPANSIONS.equals(key)
               || PREFIX.equals(key);
    }

    private static int parseMinimum(String value)
    {
        boolean percentage = value.endsWith("%");
        try
        {
            int count = Integer.parseInt(value, 0, value.length() - (percentage ? 1 : 0), 10);
            if (value.charAt(0) == '+' || count <= 0 || (percentage && count > 100))
                throw new InvalidRequestException(INVALID_MINIMUM);
            return percentage ? -count : count;
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(INVALID_MINIMUM);
        }
    }

    private static float parseTieBreaker(String value)
    {
        if (!DECIMAL.matcher(value).matches())
            throw new InvalidRequestException(INVALID_TIE_BREAKER);
        float parsed = Float.parseFloat(value);
        if (!(parsed >= 0.0f && parsed <= 1.0f))
            throw new InvalidRequestException(INVALID_TIE_BREAKER);
        return withoutNegativeZero(parsed);
    }

    /** {@code -0.0f} has other bits than {@code 0.0f}, by which {@link #equals} and {@link #hashCode} compare. */
    private static float withoutNegativeZero(float value)
    {
        return value == 0.0f ? 0.0f : value;
    }

    private static int parseNonNegativeInt(String value, String errorMessage)
    {
        if (value.isEmpty() || value.charAt(0) == '+')
            throw new InvalidRequestException(errorMessage);
        try
        {
            int parsed = Integer.parseInt(value);
            if (parsed < 0)
                throw new InvalidRequestException(errorMessage);
            return parsed;
        }
        catch (NumberFormatException e)
        {
            throw new InvalidRequestException(errorMessage);
        }
    }

    public int minimum()
    {
        return minimum;
    }

    public boolean isDisjunctive()
    {
        return minimum != 0;
    }

    public Type type()
    {
        return type;
    }

    public boolean isCrossFields()
    {
        return type == Type.CROSS_FIELDS;
    }

    public boolean hasExplicitType()
    {
        return explicitType;
    }

    public boolean hasTieBreaker()
    {
        return explicitTieBreaker;
    }

    public float tieBreaker()
    {
        return tieBreaker;
    }

    public boolean hasFuzziness()
    {
        return fuzzyAuto || fuzzinessEdits > 0;
    }

    public boolean isFuzzyAuto()
    {
        return fuzzyAuto;
    }

    public int fuzzinessEdits()
    {
        return fuzzinessEdits;
    }

    public int maxEdits(int codePoints)
    {
        if (!hasFuzziness())
            return 0;
        if (fuzzyAuto)
            return codePoints <= 2 ? 0 : (codePoints <= 5 ? 1 : 2);
        return fuzzinessEdits;
    }

    public int prefixLength()
    {
        return prefixLength;
    }

    public boolean hasPrefixLength()
    {
        return explicitPrefixLength;
    }

    @Nullable
    public Integer maxExpansions()
    {
        return maxExpansions;
    }

    public boolean isPrefix()
    {
        return prefix;
    }

    public boolean hasPatternOptions()
    {
        return hasFuzziness() || prefix;
    }

    /**
     * @param words of the query, each as often as it was typed
     * @return how many of them a row needs
     */
    public int minimumShouldMatch(int words)
    {
        if (minimum == 0)
            return words;
        return minimum > 0 ? minimum : Math.max(1, (int) ((long) words * -minimum / 100));
    }

    boolean hasExtendedWireOptions()
    {
        return type != Type.BEST_FIELDS_PER_WORD
               || tieBreaker > 0.0f
               || hasFuzziness()
               || prefix
               || prefixLength != DEFAULT_PREFIX_LENGTH
               || maxExpansions != null;
    }

    int extendedSerializedSize()
    {
        int size = Byte.BYTES;
        if (tieBreaker > 0.0f)
            size += Float.BYTES;
        if (hasFuzziness())
            size += Byte.BYTES + TypeSizes.sizeofUnsignedVInt(prefixLength);
        if (maxExpansions != null)
            size += TypeSizes.sizeofUnsignedVInt(maxExpansions.intValue());
        return size;
    }

    public String toCQLString()
    {
        if (minimum == 0
            && type == Type.BEST_FIELDS_PER_WORD
            && tieBreaker == 0.0f
            && !hasFuzziness()
            && prefixLength == DEFAULT_PREFIX_LENGTH
            && maxExpansions == null
            && !prefix)
        {
            return StringUtils.EMPTY;
        }
        StringBuilder sb = new StringBuilder("{");
        if (minimum == 1)
            appendOption(sb, OPERATOR, "OR");
        else if (minimum != 0)
            appendOption(sb, MINIMUM, minimum > 0 ? Integer.toString(minimum) : (-minimum + "%"));
        if (type != Type.BEST_FIELDS_PER_WORD)
            appendOption(sb, TYPE, type.cqlName);
        if (tieBreaker > 0.0f)
            appendOption(sb, TIE_BREAKER, Float.toString(tieBreaker));
        if (hasFuzziness())
            appendOption(sb, FUZZINESS, fuzzyAuto ? FUZZY_AUTO : Integer.toString(fuzzinessEdits));
        if (prefixLength != DEFAULT_PREFIX_LENGTH)
            appendOption(sb, PREFIX_LENGTH, Integer.toString(prefixLength));
        if (maxExpansions != null)
            appendOption(sb, MAX_EXPANSIONS, maxExpansions.toString());
        if (prefix)
            appendOption(sb, PREFIX, "true");
        sb.append('}');
        return sb.toString();
    }

    private static void appendOption(StringBuilder sb, String key, String value)
    {
        if (sb.length() > 1)
            sb.append(", ");
        sb.append('\'').append(key).append("': '").append(value).append('\'');
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        BM25Options other = (BM25Options) o;
        return minimum == other.minimum
               && type == other.type
               && Float.floatToIntBits(tieBreaker) == Float.floatToIntBits(other.tieBreaker)
               && fuzzyAuto == other.fuzzyAuto
               && fuzzinessEdits == other.fuzzinessEdits
               && prefixLength == other.prefixLength
               && Objects.equals(maxExpansions, other.maxExpansions)
               && prefix == other.prefix;
    }

    @Override
    public int hashCode()
    {
        int result = Integer.hashCode(minimum);
        result = 31 * result + type.hashCode();
        result = 31 * result + Float.floatToIntBits(tieBreaker);
        result = 31 * result + Boolean.hashCode(fuzzyAuto);
        result = 31 * result + Integer.hashCode(fuzzinessEdits);
        result = 31 * result + Integer.hashCode(prefixLength);
        result = 31 * result + Objects.hashCode(maxExpansions);
        result = 31 * result + Boolean.hashCode(prefix);
        return result;
    }

    void serialize(DataOutputPlus out) throws IOException
    {
        out.writeInt(minimum);
    }

    void serializeExtended(DataOutputPlus out) throws IOException
    {
        int flags = type.ordinal();
        if (tieBreaker > 0.0f)
            flags |= EXT_HAS_TIE_BREAKER_FLAG;
        if (hasFuzziness())
            flags |= EXT_HAS_FUZZINESS_FLAG;
        if (prefix)
            flags |= EXT_PREFIX_FLAG;
        if (maxExpansions != null)
            flags |= EXT_HAS_MAX_EXPANSIONS_FLAG;
        out.writeByte(flags);
        if (tieBreaker > 0.0f)
            out.writeFloat(tieBreaker);
        if (hasFuzziness())
        {
            int fuzzinessCode = fuzzyAuto ? FUZZY_CODE_AUTO : (fuzzinessEdits == 1 ? FUZZY_CODE_1 : FUZZY_CODE_2);
            out.writeByte(fuzzinessCode);
            out.writeUnsignedVInt32(prefixLength);
        }
        if (maxExpansions != null)
            out.writeUnsignedVInt32(maxExpansions.intValue());
    }

    static BM25Options deserialize(DataInputPlus in, boolean hasMinimum, boolean hasExtended) throws IOException
    {
        int minimum = 0;
        if (hasMinimum)
        {
            minimum = in.readInt();
            if (minimum == 0 || minimum < -100)
                throw new IOException(INVALID_MINIMUM);
        }

        Type type = Type.BEST_FIELDS_PER_WORD;
        float tieBreaker = 0.0f;
        boolean fuzzyAuto = false;
        int fuzzinessEdits = 0;
        boolean hasFuzziness = false;
        int prefixLength = DEFAULT_PREFIX_LENGTH;
        boolean prefix = false;
        Integer maxExpansions = null;

        if (hasExtended)
        {
            int flags = in.readUnsignedByte();
            if ((flags & EXT_RESERVED_FLAG) != 0)
                throw new IOException("Unknown bm25_options flags " + flags);

            int ordinal = flags & EXT_TYPE_MASK;
            Type[] values = Type.values();
            if (ordinal >= values.length)
                throw new IOException("Invalid bm25_options type ordinal " + ordinal);
            type = values[ordinal];

            if ((flags & EXT_HAS_TIE_BREAKER_FLAG) != 0)
            {
                tieBreaker = withoutNegativeZero(in.readFloat());
                if (!Float.isFinite(tieBreaker) || tieBreaker <= 0.0f || tieBreaker > 1.0f)
                    throw new IOException(INVALID_TIE_BREAKER);
                if (type == Type.MOST_FIELDS)
                    throw new IOException("Cannot combine tie_breaker with type most_fields");
            }

            if ((flags & EXT_HAS_FUZZINESS_FLAG) != 0)
            {
                int fuzzinessCode = in.readUnsignedByte();
                if (fuzzinessCode == FUZZY_CODE_AUTO)
                {
                    fuzzyAuto = true;
                    fuzzinessEdits = 2;
                }
                else if (fuzzinessCode == FUZZY_CODE_1)
                {
                    fuzzinessEdits = 1;
                }
                else if (fuzzinessCode == FUZZY_CODE_2)
                {
                    fuzzinessEdits = 2;
                }
                else
                {
                    throw new IOException("Invalid bm25_options fuzziness code " + fuzzinessCode);
                }
                hasFuzziness = true;
                prefixLength = in.readUnsignedVInt32();
                if (prefixLength < 0 || prefixLength > MAX_PREFIX_LENGTH)
                    throw new IOException(INVALID_PREFIX_LENGTH);
            }

            prefix = (flags & EXT_PREFIX_FLAG) != 0;

            if ((flags & EXT_HAS_MAX_EXPANSIONS_FLAG) != 0)
            {
                if (!hasFuzziness && !prefix)
                    throw new IOException("bm25_options max_expansions requires fuzziness or prefix");
                int maxAllowed = prefix ? MAX_PREFIX_EXPANSIONS : MAX_FUZZY_EXPANSIONS;
                int parsed = in.readUnsignedVInt32();
                if (parsed < 1 || parsed > maxAllowed)
                    throw new IOException(prefix ? INVALID_PREFIX_MAX_EXPANSIONS : INVALID_FUZZY_MAX_EXPANSIONS);
                maxExpansions = Integer.valueOf(parsed);
            }
        }

        if (minimum == 0
            && type == Type.BEST_FIELDS_PER_WORD
            && tieBreaker == 0.0f
            && !hasFuzziness
            && !prefix
            && prefixLength == DEFAULT_PREFIX_LENGTH
            && maxExpansions == null)
        {
            return NONE;
        }
        return new BM25Options(minimum,
                               type,
                               type != Type.BEST_FIELDS_PER_WORD,
                               tieBreaker,
                               tieBreaker > 0.0f,
                               fuzzyAuto,
                               fuzzinessEdits,
                               hasFuzziness,
                               prefixLength,
                               prefixLength != DEFAULT_PREFIX_LENGTH,
                               maxExpansions,
                               prefix,
                               prefix);
    }
}
