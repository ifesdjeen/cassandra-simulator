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

package org.apache.cassandra.simulator.test;

import java.security.DrbgParameters;
import java.security.GeneralSecurityException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static java.security.DrbgParameters.Capability.NONE;
import static org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider.ALGORITHM;
import static org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider.NAME;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * SimulatedProvider answers to the JDK's SHA1PRNG and DRBG names, so it must keep their contracts:
 * SHA1PRNG seeded before its first draw is deterministic, and DRBG accepts DrbgParameters instead of
 * leaving parameterised requests to SUN's unsimulated DRBG.
 */
class SimulatedSecureRandomJdkAliasContractTest
{
    @Test
    void sha1prngSeededBeforeFirstDrawIsDeterministic() throws GeneralSecurityException
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            SecureRandom a = SecureRandom.getInstance("SHA1PRNG");
            SecureRandom b = SecureRandom.getInstance("SHA1PRNG");
            SecureRandom sun = SecureRandom.getInstance("SHA1PRNG", "SUN");
            assertEquals(NAME, a.getProvider().getName());
            a.setSeed(new byte[]{ 1 });
            b.setSeed(new byte[]{ 1 });
            sun.setSeed(new byte[]{ 1 });
            byte[] x = new byte[16], y = new byte[16], z = new byte[16];
            a.nextBytes(x);
            b.nextBytes(y);
            sun.nextBytes(z);
            assertArrayEquals(x, y, "SHA1PRNG seeded with {1} before first draw must produce equal bytes");
            assertArrayEquals(z, x, "SHA1PRNG seeded with {1} before first draw must produce SUN's bytes");
        }
        finally
        {
            c.close();
        }
    }

    @Test
    void parameterizedDrbgIsSimulated() throws GeneralSecurityException
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            SecureRandom d = SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(128, NONE, null));
            assertEquals(NAME, d.getProvider().getName(), "DRBG with DrbgParameters must not fall back to an unsimulated provider");
            assertDoesNotThrow(() -> d.nextBytes(new byte[16], DrbgParameters.nextBytes(128, false, null)));
            assertDoesNotThrow(() -> d.reseed());
        }
        finally
        {
            c.close();
        }
    }

    @Test
    void drbgStrengthAboveSunsIsRejected()
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            assertThrows(NoSuchAlgorithmException.class,
                         () -> SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(512, NONE, null)));
        }
        finally
        {
            c.close();
        }
    }

    @Test
    void defaultSecureRandomIsSimulatedPrng()
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            assertEquals(ALGORITHM, new SecureRandom().getAlgorithm());
        }
        finally
        {
            c.close();
        }
    }

    @Test
    void drbgServiceConstructsWithParameters()
    {
        assertDoesNotThrow(() -> new SimulatedSecureRandomProvider().getService("SecureRandom", "DRBG")
                                                                     .newInstance(DrbgParameters.instantiation(128, NONE, null)));
    }
}
