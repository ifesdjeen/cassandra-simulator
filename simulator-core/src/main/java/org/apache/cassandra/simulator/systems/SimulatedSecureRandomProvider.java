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

import java.security.KeyPairGenerator;
import java.security.Provider;
import java.security.Security;
import java.util.List;
import java.util.concurrent.Callable;
import javax.crypto.KeyGenerator;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.utils.Closeable;

/**
 * JCA provider of SecureRandom services drawing from the simulation: {@link SimulatedSecureRandomSpi},
 * {@link SimulatedDrbgSpi} for DRBG, including parameterised requests, and {@link SimulatedSha1PrngSpi} for
 * SHA1PRNG, which keeps its contract that a seed set before the first draw replaces the state. The JDK is not
 * transformed, so the simulator takes over its randomness by installing this provider ahead of all others.
 */
public class SimulatedSecureRandomProvider extends Provider
{
    public static final String NAME = "SimulatedProvider";
    public static final String ALGORITHM = "SimulatedPRNG";

    private static final String STRONG_ALGORITHMS = "securerandom.strongAlgorithms";

    // set once the JDK's cached default SecureRandoms are known to be SimulatedSecureRandomSpi
    private static boolean claimed;

    // The JDK's own SecureRandom algorithm names whose setSeed only supplements entropy, so asking for one
    // by name also resolves here and ignoring the seed keeps its contract
    private static final List<String> ALIASES = List.of("NativePRNG", "NativePRNGBlocking", "NativePRNGNonBlocking",
                                                        "Windows-PRNG");

    public SimulatedSecureRandomProvider()
    {
        super(NAME, "1.0", "SecureRandom drawing from the running Simulator's RandomSource");
        // first, so new SecureRandom() resolves to it
        putService(new Service(this, "SecureRandom", ALGORITHM, SimulatedSecureRandomSpi.class.getName(), ALIASES, null));
        putService(new Service(this, "SecureRandom", "DRBG", SimulatedDrbgSpi.class.getName(), null, null));
        putService(new Service(this, "SecureRandom", "SHA1PRNG", SimulatedSha1PrngSpi.class.getName(), null, null));
    }

    /**
     * Make every SecureRandom the JDK hands out, including getInstanceStrong(), draw from the given
     * RandomSource until the returned Closeable removes the provider and restores the strong algorithms.
     *
     * The JDK's JVM-lifetime caches of default SecureRandoms must first be filled while this provider is
     * installed; install fills them, and throws, leaving nothing installed, if they were filled before.
     */
    public static Closeable install(RandomSource random)
    {
        if (Security.insertProviderAt(new SimulatedSecureRandomProvider(), 1) == -1)
            throw new IllegalStateException(NAME + " is already installed; is another Simulator still open?");

        // null if the security config does not define it
        String strongAlgorithms = Security.getProperty(STRONG_ALGORITHMS);
        Closeable uninstall = () -> {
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

        try
        {
            Security.setProperty(STRONG_ALGORITHMS, ALGORITHM + ':' + NAME);
            claimJdkCachedSecureRandoms();
        }
        catch (Throwable t)
        {
            uninstall.close();
            throw t;
        }
        SimulatedSecureRandomSpi.random = random;
        return uninstall;
    }

    /**
     * The JDK keeps default SecureRandoms in JVM-lifetime caches that ignore later provider changes:
     * SunJCE.getRandom() (SunJCE KeyGenerators/ciphers) and JCAUtil.getSecureRandom() (EC/RSA/DSA/XDH/EdDSA
     * KeyPairGenerators). Drive one default-randomness consumer of each. If the cache is empty this fills it
     * with SimulatedSecureRandomSpi; if the SPI is never reached, the cache was filled before the first
     * Simulator with an OS-seeded instance that would silently break replay.
     */
    private static void claimJdkCachedSecureRandoms()
    {
        if (claimed)
            return;

        // explicit providers target exactly these caches; no init() call, because
        // KeyPairGenerator.initialize(int) would use JCAUtil.getDefSecureRandom() instead
        claim("SunJCE.getRandom() (AES KeyGenerator)", "SunJCE", () -> KeyGenerator.getInstance("AES", "SunJCE").generateKey());
        claim("JCAUtil.getSecureRandom() (EC KeyPairGenerator)", "SunEC", () -> KeyPairGenerator.getInstance("EC", "SunEC").generateKeyPair());
        // the caches are never reassigned
        claimed = true;
    }

    private static void claim(String cache, String provider, Callable<?> consumer)
    {
        // a security config without the provider cannot fill this cache through it
        if (Security.getProvider(provider) == null)
            return;

        // the calling thread is not simulated, so the SPI serves it real bytes and the simulation's draws are untouched
        long draws = SimulatedSecureRandomSpi.draws.get();
        try
        {
            consumer.call();
        }
        catch (Exception e)
        {
            throw new IllegalStateException("Could not drive " + cache, e);
        }

        if (SimulatedSecureRandomSpi.draws.get() == draws)
            throw new IllegalStateException("The JDK cached a non-simulated SecureRandom in " + cache
                                            + " before the first Simulator was opened in this JVM, so key generation would draw OS entropy and"
                                            + " seeds would not replay. Run no JDK crypto before the first Simulator, or use a fresh JVM.");
    }
}
