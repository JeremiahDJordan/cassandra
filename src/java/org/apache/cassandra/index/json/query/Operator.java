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

/**
 * The operators of a {@link Filter.Condition}. A negation accepts every valid document that the operator does not.
 */
public enum Operator
{
    EQ, NE,
    GT, GTE, LT, LTE,
    /** Unlike the opposite ranges also for a missing path and for values of other types. */
    NOT_GT, NOT_GTE, NOT_LT, NOT_LTE,
    IN, NOT_IN,
    /** Every value of the list. */
    ALL,
    /** At least one value of the list is missing. */
    NOT_ALL,
    EXISTS, NOT_EXISTS,
    SIZE, NOT_SIZE,
    /** An element of an array is in a range. */
    ELEM_MATCH, NOT_ELEM_MATCH,
    /** A string, or an element that is one, matches a pattern. */
    LIKE, NOT_LIKE,
    /** A string, or an element that is one, is the operand but for a few edits. */
    FUZZY, NOT_FUZZY,
    /** A string, or an element that is one, matches a regular expression. */
    REGEXP, NOT_REGEXP,
    /** A point, or an element that is one, is in an area. It has no negation. */
    GEO_WITHIN;

    /**
     * @return the operator that takes the place of this one under a {@code $not}
     */
    public Operator negation()
    {
        switch (this)
        {
            case EQ:
                return NE;
            case NE:
                return EQ;
            case GT:
                return NOT_GT;
            case GTE:
                return NOT_GTE;
            case LT:
                return NOT_LT;
            case LTE:
                return NOT_LTE;
            case NOT_GT:
                return GT;
            case NOT_GTE:
                return GTE;
            case NOT_LT:
                return LT;
            case NOT_LTE:
                return LTE;
            case IN:
                return NOT_IN;
            case NOT_IN:
                return IN;
            case ALL:
                return NOT_ALL;
            case NOT_ALL:
                return ALL;
            case EXISTS:
                return NOT_EXISTS;
            case NOT_EXISTS:
                return EXISTS;
            case SIZE:
                return NOT_SIZE;
            case NOT_SIZE:
                return SIZE;
            case ELEM_MATCH:
                return NOT_ELEM_MATCH;
            case NOT_ELEM_MATCH:
                return ELEM_MATCH;
            case LIKE:
                return NOT_LIKE;
            case NOT_LIKE:
                return LIKE;
            case FUZZY:
                return NOT_FUZZY;
            case NOT_FUZZY:
                return FUZZY;
            case REGEXP:
                return NOT_REGEXP;
            case NOT_REGEXP:
                return REGEXP;
            default:
                throw new IllegalStateException("No negation of " + this);
        }
    }

    public boolean isRange()
    {
        return this == GT || this == GTE || this == LT || this == LTE;
    }

    public boolean isNegatedRange()
    {
        return this == NOT_GT || this == NOT_GTE || this == NOT_LT || this == NOT_LTE;
    }

    public boolean isLowerBound()
    {
        return this == GT || this == GTE;
    }

    /**
     * @return whether the operand is a {@link org.apache.cassandra.index.json.pattern.StringPattern}
     */
    public boolean isPattern()
    {
        return this == LIKE || this == NOT_LIKE || this == FUZZY || this == NOT_FUZZY || this == REGEXP || this == NOT_REGEXP;
    }
}
