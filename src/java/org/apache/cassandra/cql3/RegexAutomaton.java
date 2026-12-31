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

package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.Transition;

/**
 * Builds the automaton of a {@code REGEX} pattern, over Unicode code points, from the expression parsed by Lucene.
 * <p>
 * {@link RegExp#toAutomaton} minimizes the automaton of every subexpression, which takes seconds and gigabytes for some
 * short patterns, and only limits the size of single repetitions. This class doesn't minimize, and checks the size of
 * each automaton before building it. It also refuses the {@code (?} groups and the backreferences of other regular
 * expression languages, which Lucene parses as literal characters.
 */
final class RegexAutomaton
{
    private static final int MAX_LENGTH = 1_000;
    private static final int MAX_STATES = LikePatterns.MAX_STATES;
    private static final int MAX_TRANSITIONS = 10 * MAX_STATES;

    private RegexAutomaton()
    {
    }

    /**
     * @param pattern a pattern in the syntax of {@link RegExp}, without its optional operators
     * @return the deterministic automaton
     * @throws IllegalArgumentException if the pattern is invalid or too large
     */
    static Automaton build(String pattern)
    {
        if (pattern.codePointCount(0, pattern.length()) > MAX_LENGTH)
            throw new IllegalArgumentException("REGEX exceeds " + MAX_LENGTH + " characters");

        checkUnsupportedSyntax(pattern);
        try
        {
            // the index searches don't accept the dead states that a part matching nothing leaves, such as [^\w\W]
            return determinize(Operations.removeDeadStates(build(new RegExp(pattern, RegExp.NONE))));
        }
        catch (StackOverflowError e)
        {
            throw new IllegalArgumentException("REGEX is nested too deeply");
        }
    }

    /**
     * @param pattern that {@link #build} accepts
     * @return a pattern in the internal form of {@link LikePatterns} that matches all strings that this one does, and maybe others
     */
    static String toLike(String pattern)
    {
        StringBuilder like = new StringBuilder();
        addLike(new RegExp(pattern, RegExp.NONE), like);
        return like.toString();
    }

    private static void addLike(RegExp expression, StringBuilder like)
    {
        switch (expression.kind)
        {
            case REGEXP_CONCATENATION:
                addLike(expression.exp1, like);
                addLike(expression.exp2, like);
                break;
            case REGEXP_CHAR:
                like.append(LikePatterns.escape(Character.toString(expression.c)));
                break;
            case REGEXP_STRING:
                like.append(LikePatterns.escape(expression.s));
                break;
            default:
                like.append('%');
        }
    }

    private static void checkUnsupportedSyntax(String pattern)
    {
        for (int i = 0; i < pattern.length(); i = nextIndex(pattern, i))
        {
            if (pattern.startsWith("(?", i))
                throw new IllegalArgumentException("REGEX doesn't support (? groups; use \\? for a literal question mark");
            if (pattern.charAt(i) == '\\' && i + 1 < pattern.length() && "0123456789".indexOf(pattern.charAt(i + 1)) >= 0)
                throw new IllegalArgumentException("REGEX doesn't support backreferences");
        }
    }

    /**
     * Returns the index after the character, escaped character, quoted text or character class at the given index.
     */
    private static int nextIndex(String pattern, int index)
    {
        switch (pattern.charAt(index))
        {
            case '"':
                int quote = pattern.indexOf('"', index + 1);
                return quote < 0 ? pattern.length() : quote + 1;
            case '[':
                int end = pattern.startsWith("^", index + 1) ? index + 2 : index + 1;
                do
                {
                    boolean range = canStartRange(pattern, end);
                    end = nextCharacter(pattern, end);
                    if (range && pattern.startsWith("-", end))
                        end = nextCharacter(pattern, end + 1);
                }
                while (end < pattern.length() && pattern.charAt(end) != ']');
                return end + 1;
            default:
                return nextCharacter(pattern, index);
        }
    }

    /**
     * Returns the index after the character or escaped character at the given index.
     */
    private static int nextCharacter(String pattern, int index)
    {
        int character = pattern.startsWith("\\", index) ? index + 1 : index;
        return character < pattern.length() ? character + Character.charCount(pattern.codePointAt(character)) : character + 1;
    }

    /**
     * Whether a hyphen makes a range after this character of a character class. As in the parser of Lucene, it doesn't
     * after a predefined class or an escaped backslash.
     */
    private static boolean canStartRange(String pattern, int index)
    {
        return !pattern.startsWith("\\", index)
               || index + 1 == pattern.length()
               || "dDwWsS\\".indexOf(pattern.charAt(index + 1)) < 0;
    }

    /**
     * Determinizes the automaton. Lucene limits the number of states it visits, but not the transitions it follows from
     * each of them, so the limit is lower for an automaton with many transitions from one state.
     */
    private static Automaton determinize(Automaton automaton)
    {
        int maxTransitions = 1;
        for (int state = 0; state < automaton.getNumStates(); state++)
            maxTransitions = Math.max(maxTransitions, automaton.getNumTransitions(state));

        Automaton result = Operations.determinize(automaton, Math.min(MAX_STATES, MAX_TRANSITIONS / maxTransitions));
        checkSize(result.getNumStates(), result.getNumTransitions());
        return result;
    }

    private static Automaton build(RegExp expression)
    {
        switch (expression.kind)
        {
            case REGEXP_UNION:
                return union(expression);
            case REGEXP_CONCATENATION:
                List<Automaton> parts = new ArrayList<>();
                addParts(expression, parts);
                return concatenate(parts);
            // Without the optional operators, only a negated character class has an intersection and a complement.
            case REGEXP_INTERSECTION:
                return Operations.intersection(build(expression.exp1), build(expression.exp2));
            case REGEXP_COMPLEMENT:
                return Operations.complement(build(expression.exp1), MAX_STATES);
            case REGEXP_OPTIONAL:
                return optional(build(expression.exp1));
            case REGEXP_REPEAT:
                RegExp repeated = expression.exp1;
                while (repeated.kind == RegExp.Kind.REGEXP_REPEAT || repeated.kind == RegExp.Kind.REGEXP_OPTIONAL)
                    repeated = repeated.exp1;
                return repeatAtLeast(build(repeated), 0);
            case REGEXP_REPEAT_MIN:
                return repeatAtLeast(build(expression.exp1), expression.min);
            case REGEXP_REPEAT_MINMAX:
                return repeat(build(expression.exp1), expression.min, expression.max);
            default:
                // a literal or a single character
                return expression.toAutomaton(MAX_STATES);
        }
    }

    private static void addParts(RegExp expression, List<Automaton> parts)
    {
        if (expression.kind == RegExp.Kind.REGEXP_CONCATENATION)
        {
            addParts(expression.exp1, parts);
            addParts(expression.exp2, parts);
        }
        else
        {
            parts.add(build(expression));
        }
    }

    private static Automaton union(RegExp expression)
    {
        // the alternatives of a single character, such as those of a character class, share their two states
        Automaton characters = new Automaton();
        characters.createState();
        characters.setAccept(characters.createState(), true);

        List<Automaton> alternatives = new ArrayList<>();
        addAlternatives(expression, characters, alternatives);
        characters.finishState();
        if (characters.getNumTransitions() > 0)
            alternatives.add(characters);

        // one more state, with the initial transitions of all the alternatives
        long states = 1;
        long transitions = 0;
        for (Automaton alternative : alternatives)
        {
            states += alternative.getNumStates();
            transitions += alternative.getNumTransitions() + initialTransitions(alternative);
        }
        checkSize(states, transitions);
        return alternatives.size() == 1 ? alternatives.get(0) : Operations.union(alternatives);
    }

    private static void addAlternatives(RegExp expression, Automaton characters, List<Automaton> alternatives)
    {
        switch (expression.kind)
        {
            case REGEXP_UNION:
                addAlternatives(expression.exp1, characters, alternatives);
                addAlternatives(expression.exp2, characters, alternatives);
                break;
            case REGEXP_CHAR:
            case REGEXP_CHAR_RANGE:
            case REGEXP_ANYCHAR:
            case REGEXP_PRE_CLASS:
                addTransitions(build(expression), 0, characters, 0, 0);
                break;
            default:
                alternatives.add(build(expression));
        }
    }

    private static Automaton optional(Automaton automaton)
    {
        if (acceptsEmpty(automaton))
            return automaton;

        checkSize(automaton.getNumStates() + 1, automaton.getNumTransitions() + initialTransitions(automaton));
        return Operations.optional(automaton);
    }

    private static Automaton repeatAtLeast(Automaton automaton, int min)
    {
        if (acceptsEmpty(automaton))
            min = 0;

        // Lucene doesn't accept the empty string for the repetition of an automaton without states
        if (min == 0 && automaton.getNumStates() == 0)
            return Automata.makeEmptyString();

        checkRepetition(automaton, Math.max(1, min));
        List<Automaton> parts = new ArrayList<>(Collections.nCopies(min, automaton));
        parts.add(Operations.repeat(automaton));
        return concatenate(parts);
    }

    /**
     * Links the copies of the automaton in a chain. {@link Operations#repeat(Automaton, int, int)} takes quadratic time.
     */
    private static Automaton repeat(Automaton automaton, int min, int max)
    {
        if (min > max)
            throw new IllegalArgumentException("REGEX repetition has a minimum of " + min + " and a maximum of " + max);

        checkRepetition(automaton, Math.max(1, max));
        if (acceptsEmpty(automaton))
            min = 0;

        Automaton result = new Automaton();
        int states = automaton.getNumStates();
        for (int state = 0; state <= max * states; state++)
            result.createState();

        result.setAccept(0, min == 0);
        if (max > 0 && states > 0)
            addTransitions(automaton, 0, result, 0, 1);

        for (int copy = 1; copy <= max; copy++)
        {
            int offset = 1 + (copy - 1) * states;
            for (int state = 0; state < states; state++)
            {
                addTransitions(automaton, state, result, offset + state, offset);
                if (automaton.isAccept(state))
                {
                    result.setAccept(offset + state, copy >= min);
                    if (copy < max)
                        addTransitions(automaton, 0, result, offset + state, offset + states);
                }
            }
        }
        result.finishState();
        return result;
    }

    private static void addTransitions(Automaton from, int state, Automaton to, int source, int offset)
    {
        Transition transition = new Transition();
        int count = from.initTransition(state, transition);
        for (int i = 0; i < count; i++)
        {
            from.getNextTransition(transition);
            to.addTransition(source, offset + transition.dest, transition.min, transition.max);
        }
    }

    private static Automaton concatenate(List<Automaton> parts)
    {
        long states = 0;
        long transitions = 0;
        // the transitions that the accepting states of a part get, from the next parts up to one that can't be empty
        long next = 0;
        for (int i = parts.size() - 1; i >= 0; i--)
        {
            Automaton part = parts.get(i);
            states += part.getNumStates();
            transitions += part.getNumTransitions() + acceptingStates(part) * next;
            next = initialTransitions(part) + (acceptsEmpty(part) ? next : 0);
        }
        checkSize(states, transitions);
        return Operations.concatenate(parts);
    }

    private static void checkRepetition(Automaton automaton, long copies)
    {
        long transitions = automaton.getNumTransitions() + acceptingStates(automaton) * initialTransitions(automaton);
        checkSize(copies * Math.max(1, automaton.getNumStates()), copies * transitions);
    }

    private static boolean acceptsEmpty(Automaton automaton)
    {
        return automaton.getNumStates() > 0 && automaton.isAccept(0);
    }

    private static long acceptingStates(Automaton automaton)
    {
        long count = 0;
        for (int state = 0; state < automaton.getNumStates(); state++)
        {
            if (automaton.isAccept(state))
                count++;
        }
        return count;
    }

    private static long initialTransitions(Automaton automaton)
    {
        return automaton.getNumStates() == 0 ? 0 : automaton.getNumTransitions(0);
    }

    private static void checkSize(long states, long transitions)
    {
        if (states > MAX_STATES)
            throw new IllegalArgumentException("REGEX exceeds " + MAX_STATES + " states");
        if (transitions > MAX_TRANSITIONS)
            throw new IllegalArgumentException("REGEX exceeds " + MAX_TRANSITIONS + " transitions");
    }
}
