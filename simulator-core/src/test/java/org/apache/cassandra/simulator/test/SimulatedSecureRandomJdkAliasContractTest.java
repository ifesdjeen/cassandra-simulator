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
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Repro: SimulatedSecureRandomProvider answers to the JDK's PRNG names but breaks their contracts.
 *
 * Expected: SHA1PRNG instances seeded identically ({1}) before their first draw produce equal bytes; DRBG requested
 * with DrbgParameters comes from SimulatedProvider (or fails with NoSuchAlgorithmException).
 * Actual: SHA1PRNG ignores setSeed and draws different bytes from the shared RandomSource; DRBG with
 * DrbgParameters silently comes from SUN's real, unsimulated DRBG.
 *
 * Failure criterion: the repro passes its bug check when at least one of these assertions fails as described:
 * case 1 fails with arrays not equal, case 2 fails with expected:&lt;SimulatedProvider&gt; but was:&lt;SUN&gt;.
 */
class SimulatedSecureRandomJdkAliasContractTest
{
    // TRIGGER: two SHA1PRNG instances, same setSeed({1}) before first draw
    // HARNESS: provider installed directly via install(new RandomSource.Default())
    // ORACLE:  both draws equal (SUN SHA1PRNG contract)
    @Test
    void sha1prngSeededBeforeFirstDrawIsDeterministic() throws NoSuchAlgorithmException
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            SecureRandom a = SecureRandom.getInstance("SHA1PRNG");
            SecureRandom b = SecureRandom.getInstance("SHA1PRNG");
            a.setSeed(new byte[]{ 1 });
            b.setSeed(new byte[]{ 1 });
            byte[] x = new byte[1], y = new byte[1];
            a.nextBytes(x);
            b.nextBytes(y);
            assertArrayEquals(x, y, "SHA1PRNG from " + a.getProvider().getName() + " seeded with {1} before first draw must produce equal bytes");
        }
        finally
        {
            c.close();
        }
    }

    // TRIGGER: SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(...))
    // HARNESS: provider installed directly via install(new RandomSource.Default())
    // ORACLE:  instance comes from SimulatedProvider, or NoSuchAlgorithmException (fails loudly)
    @Test
    void parameterizedDrbgIsSimulatedOrFailsLoudly()
    {
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        try
        {
            SecureRandom d;
            try
            {
                d = SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(128, DrbgParameters.Capability.NONE, null));
            }
            catch (NoSuchAlgorithmException e)
            {
                return; // failing loudly is acceptable
            }
            assertEquals(SimulatedSecureRandomProvider.NAME, d.getProvider().getName(), "DRBG with DrbgParameters must not silently fall back to an unsimulated provider");
        }
        finally
        {
            c.close();
        }
    }
}
