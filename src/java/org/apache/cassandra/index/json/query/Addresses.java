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

import javax.annotation.Nullable;

import com.google.common.base.CharMatcher;
import com.google.common.net.InetAddresses;

/**
 * Reads IPv4 and IPv6 addresses, without the network and the interfaces of the node: {@code InetAddress.getByName}
 * asks a resolver for every text that it does not take for an address.
 */
final class Addresses
{
    /** Without other digits than those of ASCII, nor the {@code %} before a scope. */
    private static final CharMatcher ACCEPTED = CharMatcher.anyOf("0123456789abcdefABCDEF:.");

    private Addresses()
    {
    }

    /**
     * @return the 4 or 16 bytes of the address, 4 also for an IPv4 address mapped in IPv6, or {@code null} if the text
     * is not an address in one of the forms {@code 127.0.0.1} and {@code ::1}
     */
    @Nullable
    static byte[] parse(String text)
    {
        if (!ACCEPTED.matchesAllOf(text) || !InetAddresses.isInetAddress(text))
            return null;
        return InetAddresses.forString(text).getAddress();
    }
}
