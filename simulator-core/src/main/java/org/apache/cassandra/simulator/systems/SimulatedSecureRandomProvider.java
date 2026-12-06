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

package org.apache.cassandra.simulator.systems;

import java.security.Provider;
import java.security.Security;
import java.util.List;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.utils.Closeable;

/**
 * JCA provider whose only service is {@link SimulatedSecureRandomSpi}. The JDK is not transformed,
 * so the simulator takes over its randomness by installing this provider ahead of all others.
 */
public class SimulatedSecureRandomProvider extends Provider
{
    public static final String NAME = "SimulatedProvider";
    public static final String ALGORITHM = "SimulatedPRNG";

    private static final String STRONG_ALGORITHMS = "securerandom.strongAlgorithms";

    // The JDK's own SecureRandom algorithm names, so asking for one by name also resolves here
    private static final List<String> ALIASES = List.of("NativePRNG", "NativePRNGBlocking", "NativePRNGNonBlocking",
                                                        "DRBG", "SHA1PRNG", "Windows-PRNG");

    public SimulatedSecureRandomProvider()
    {
        super(NAME, "1.0", "SecureRandom drawing from the running Simulator's RandomSource");
        putService(new Service(this, "SecureRandom", ALGORITHM, SimulatedSecureRandomSpi.class.getName(), ALIASES, null));
    }

    /**
     * Make every SecureRandom the JDK hands out, including getInstanceStrong(), draw from the given
     * RandomSource until the returned Closeable removes the provider and restores the strong algorithms.
     */
    public static Closeable install(RandomSource random)
    {
        if (Security.insertProviderAt(new SimulatedSecureRandomProvider(), 1) == -1)
            throw new IllegalStateException(NAME + " is already installed; is another Simulator still open?");

        // null if the security config does not define it
        String strongAlgorithms = Security.getProperty(STRONG_ALGORITHMS);
        Security.setProperty(STRONG_ALGORITHMS, ALGORITHM + ':' + NAME);
        SimulatedSecureRandomSpi.random = random;
        return () -> {
            SimulatedSecureRandomSpi.random = null;
            try
            {
                // Security has no remove and rejects null; getInstanceStrong() treats "" exactly like an absent property
                Security.setProperty(STRONG_ALGORITHMS, strongAlgorithms == null ? "" : strongAlgorithms);
            }
            finally
            {
                Security.removeProvider(NAME);
            }
            assert Security.getProvider(NAME) == null : NAME + " still installed after close";
        };
    }
}
