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

package org.apache.cassandra.index.sai.disk.json;

import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.SearchSteps;

/**
 * Tests the strings of one kind at a path, given in the order of their keys. Of each only the bytes are read that it doesn't share with the one before, and only until no
 * match begins with them.
 */
final class KeyPattern
{
    private final StringPattern pattern;
    private final StepCounter steps;
    /** A string in compressed keys counts twice. */
    private final int timesPerByte;
    /** All keys that can match begin with it. */
    private final byte[] start;
    /** Where the string begins in a key. */
    private final int stringAt;
    /** The first bytes of the last key that were read, and the states before each byte of its string. */
    private byte[] key;
    private int[] states;
    private int read;
    private boolean isDead;
    private boolean isOver;
    private boolean isDoubtful;
    /** Of the part of the pattern that a string must have to match, or 0. */
    private final int partLength;
    /** The last key of {@link #canMatchIn}. */
    private byte[] scanned = new byte[SegmentKeys.MAX_STRING_BYTES];
    /** Where the part ends in the last key, 0 if it isn't there. */
    private int endOfPart;

    /**
     * @param prefix of the values or the elements at a path
     */
    KeyPattern(StringPattern pattern, byte[] prefix, StepCounter steps, boolean isCompressed)
    {
        this.pattern = pattern;
        this.steps = steps;
        this.timesPerByte = isCompressed ? 2 : 1;
        this.start = start(pattern, prefix);
        this.stringAt = prefix.length + 1;
        this.key = Arrays.copyOf(start, start.length + SegmentKeys.MAX_STRING_BYTES);
        this.states = new int[key.length + 1];
        states[stringAt] = pattern.start();
        for (int i = stringAt; i < start.length; i++)
            states[i + 1] = pattern.step(states[i], start[i]);
        this.read = stringAt;
        this.partLength = pattern.partLength();
    }

    /**
     * @return the start of all keys that can match
     */
    static byte[] start(StringPattern pattern, byte[] prefix)
    {
        byte[] ofString = pattern.prefix();
        int length = Math.min(ofString.length, SegmentKeys.MAX_STRING_BYTES);
        byte[] start = Arrays.copyOf(prefix, prefix.length + 1 + length);
        start[prefix.length] = SegmentKeys.STRING;
        System.arraycopy(ofString, 0, start, prefix.length + 1, length);
        return start;
    }

    /**
     * @param start of keys, with a path
     * @return the first bytes after all keys that begin with it
     */
    static byte[] end(byte[] start)
    {
        // there is a kind before the string, which isn't 0xFF
        int last = start.length - 1;
        while (start[last] == (byte) 0xFF)
            last--;
        byte[] end = Arrays.copyOf(start, last + 1);
        end[last]++;
        return end;
    }

    byte[] start()
    {
        return start;
    }

    /**
     * @param bytes that have the key without the bytes that it shares with the one tested before
     * @param from where they are
     * @param shared how many are shared at least
     * @param length of the key
     * @return whether the key is a string that matches, or the start of a longer one that can match
     */
    boolean test(byte[] bytes, int from, int shared, int length)
    {
        steps.add(SearchSteps.walked(timesPerByte * Math.max(0, length - Math.max(stringAt, shared))));
        if (partLength > 0)
            return testPartFirst(bytes, from, shared, length);
        if (isDead && shared >= read)
            return false;
        isDead = false;
        if (length > key.length)
        {
            key = Arrays.copyOf(key, 2 * length);
            states = Arrays.copyOf(states, key.length + 1);
        }
        read = shared;
        while (read < length)
        {
            byte next = bytes[from + read - shared];
            if (read < start.length)
            {
                if (next != start[read])
                {
                    isOver = true;
                    return false;
                }
                read++;
                continue;
            }
            key[read] = next;
            int state = pattern.step(states[read], next);
            read++;
            states[read] = state;
            if (state == StringPattern.NONE)
            {
                isDead = true;
                return false;
            }
        }
        boolean isCut = length - stringAt >= SegmentKeys.MAX_STRING_BYTES;
        isDoubtful = isCut && !pattern.isMatchWithAnyEnd(states[length]);
        return length >= start.length && (isCut || pattern.isMatch(states[length]));
    }

    /**
     * @return with how many bytes of the last key no other can match, 0 if that isn't known
     */
    int deadLength()
    {
        return isDead ? read : 0;
    }

    /**
     * @param keys how many weren't tested as they can't match
     */
    void countSkipped(int keys)
    {
        steps.add((long) keys * SearchSteps.KEY_SKIPPED);
    }

    /**
     * @return whether only the document tells if the string of the last key that was accepted matches
     */
    boolean isDoubtful()
    {
        return isDoubtful;
    }

    private boolean testPartFirst(byte[] bytes, int from, int shared, int length)
    {
        if (length > key.length)
        {
            key = Arrays.copyOf(key, 2 * length);
            states = Arrays.copyOf(states, key.length + 1);
        }
        System.arraycopy(bytes, from, key, shared, length - shared);
        if (shared < start.length && !Arrays.equals(key, 0, Math.min(length, start.length), start, 0, start.length))
        {
            isOver = true;
            return false;
        }
        // the states before the bytes that have changed stay right
        read = Math.max(stringAt, Math.min(read, shared));
        if (endOfPart == 0 || endOfPart > shared)
            endOfPart = pattern.endOfPart(key, Math.max(stringAt, shared - partLength + 1), length);
        boolean isCut = length - stringAt >= SegmentKeys.MAX_STRING_BYTES;
        isDoubtful = isCut;
        if (endOfPart == 0)
            return isCut;
        while (read < length)
        {
            int state = pattern.step(states[read], key[read]);
            if (state == StringPattern.NONE)
                return false;
            states[++read] = state;
        }
        isDoubtful = isCut && !pattern.isMatchWithAnyEnd(states[length]);
        return isCut || pattern.isMatch(states[length]);
    }

    /**
     * @return whether a match can begin with any bytes, so that no strings are left out by how they begin
     */
    boolean canBeginWithAny()
    {
        return partLength > 0;
    }

    /**
     * @param from the first bytes of a key, which {@link #start} is the start of
     * @param to the same of a later key, or {@code null} for the end of those that can match
     * @return whether a key that matches can be between them
     */
    boolean canMatchBetween(byte[] from, @Nullable byte[] to)
    {
        steps.add(SearchSteps.KEY_WALKED);
        int state = pattern.start();
        for (int i = stringAt; i < from.length && state != StringPattern.NONE; i++)
            state = pattern.step(state, from[i]);
        if (state != StringPattern.NONE)
            return true;
        byte[] next = pattern.next(Arrays.copyOfRange(from, stringAt, from.length), from.length - stringAt);
        return next != null && (to == null || Arrays.compareUnsigned(next, 0, next.length, to, stringAt, to.length) < 0);
    }

    /**
     * @return whether the last key is after all that can match
     */
    boolean isOver()
    {
        return isOver;
    }

    /**
     * Looks only for the part that all strings have that match, which takes less than to {@link #test} each key, and few blocks have it.
     *
     * @param block the keys as they are stored, each without what it shares with the one before
     * @return whether one of them has to be tested
     */
    boolean canMatchIn(byte[] block, int length)
    {
        int keys = 0;
        for (int place = 0, before = 0; place < length; keys++)
        {
            int shared = block[place++];
            int rest = block[place++];
            // the first one has all of its bytes
            if (keys == 0 && shared >= 0)
                shared = 0;
            int end = shared + rest;
            // the test of each key reads long lengths and cut strings, and tells if the block is damaged
            if (shared < 0 || rest < 0 || shared > before || rest > length - place || end - stringAt >= SegmentKeys.MAX_STRING_BYTES)
                return true;
            before = end;
            if (scanned.length < end)
                scanned = Arrays.copyOf(scanned, 2 * end);
            for (int i = shared; i < end; i++)
                scanned[i] = block[place++];
            if (shared < start.length && (end < start.length || !Arrays.equals(scanned, 0, start.length, start, 0, start.length)))
                return true;
            if (pattern.endOfPart(scanned, Math.max(stringAt, shared - partLength + 1), end) > 0)
                return true;
        }
        steps.add((long) keys * SearchSteps.KEY_WALKED + (long) timesPerByte * (length - 2 * keys) / 4);
        return false;
    }

    /**
     * @return where the next match can be if it isn't among the next keys: the start of a key after the last one, or {@code null} if a match can begin as the last one
     */
    @Nullable
    byte[] next()
    {
        if (!isDead)
            return null;
        byte[] next = pattern.next(Arrays.copyOfRange(key, stringAt, read), read - stringAt);
        if (next == null)
        {
            isOver = true;
            return null;
        }
        byte[] target = Arrays.copyOf(start, stringAt + next.length);
        System.arraycopy(next, 0, target, stringAt, next.length);
        return target;
    }
}
