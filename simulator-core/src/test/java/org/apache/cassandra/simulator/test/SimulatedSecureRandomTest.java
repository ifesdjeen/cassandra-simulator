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
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.Security;
import java.util.Arrays;
import java.util.Base64;
import javax.crypto.KeyGenerator;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider.ALGORITHM;
import static org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider.NAME;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class SimulatedSecureRandomTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";
    private static final String STRONG_ALGORITHMS = "securerandom.strongAlgorithms";
    private static final String RESULT_PROPERTY = SimulatedSecureRandomTest.class.getName() + ".result";

    @Test
    void everySecureRandomResolvesToSimulatedProvider()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            try
            {
                assertSimulated("new SecureRandom()", new SecureRandom());
                assertSimulated(ALGORITHM, SecureRandom.getInstance(ALGORITHM));
                assertSimulated("NativePRNG", SecureRandom.getInstance("NativePRNG"));
                assertSimulated("DRBG", SecureRandom.getInstance("DRBG"));
                assertSimulated("DRBG with params", SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(128, DrbgParameters.Capability.NONE, null)));
                assertSimulated("getInstanceStrong()", SecureRandom.getInstanceStrong());
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
    }

    @Test
    void sameSeedDrawsSameBytesAndSetSeedHasNoEffect()
    {
        String drawn = drawBytes(42L, null);
        assertEquals(drawn, drawBytes(42L, null), "same seed must draw the same bytes");
        // only for the names whose setSeed supplements entropy; a seed replaces SHA1PRNG's state
        assertEquals(drawn, drawBytes(42L, new byte[]{ 1, 2, 3 }), "setSeed must not change the bytes");
        assertNotEquals(drawn, drawBytes(43L, null), "the simulation seed must determine the bytes");
    }

    @Test
    void sameSeedDrawsSameBytesFromUnseededSha1prngAndParameterisedDrbg()
    {
        assertEquals(drawJdkAlgorithmBytes(42L), drawJdkAlgorithmBytes(42L), "same seed must draw the same bytes");
    }

    @Test
    void sameSeedGeneratesSameKeysWithDefaultRandomness()
    {
        assertEquals(generateKeys(42L), generateKeys(42L), "same seed must generate the same keys");
    }

    @Test
    void drawingOutsideRunningSimulatorUsesRealRandomness() throws GeneralSecurityException
    {
        SecureRandom random = SecureRandom.getInstance(ALGORITHM, new SimulatedSecureRandomProvider());
        byte[] first = new byte[32], second = new byte[32];
        random.nextBytes(first);
        random.nextBytes(second);
        assertFalse(Arrays.equals(first, second), "draws outside a simulation must be random");
        assertEquals(16, random.generateSeed(16).length);
    }

    @Test
    void instanceCreatedInsideSimulationKeepsWorkingAfterClose()
    {
        SecureRandom cached;
        try (Closeable ignore = SimulatedSecureRandomProvider.install(new RandomSource.Default()))
        {
            cached = new SecureRandom();
            assertEquals(NAME, cached.getProvider().getName());
        }
        assertDoesNotThrow(() -> cached.nextBytes(new byte[16]));
        assertEquals(4, cached.generateSeed(4).length);
    }

    @Test
    void closeRemovesProviderAndRestoresStrongAlgorithms()
    {
        String strongAlgorithms = Security.getProperty(STRONG_ALGORITHMS);
        try (Simulator ignore = new Simulator(42L, PREFIX))
        {
            assertEquals(NAME, Security.getProviders()[0].getName());
            assertEquals(ALGORITHM + ':' + NAME, Security.getProperty(STRONG_ALGORITHMS));
        }
        assertNull(Security.getProvider(NAME));
        assertEquals(strongAlgorithms, Security.getProperty(STRONG_ALGORITHMS));
    }

    private static void assertSimulated(String description, SecureRandom random)
    {
        if (!NAME.equals(random.getProvider().getName()))
            throw new AssertionError(description + " resolved to " + random.getProvider().getName());
    }

    private static String drawBytes(long seed, byte[] setSeed)
    {
        return simulate(seed, () -> {
            SecureRandom random = new SecureRandom();
            if (setSeed != null)
                random.setSeed(setSeed);
            byte[] bytes = new byte[32];
            random.nextBytes(bytes);
            System.setProperty(RESULT_PROPERTY, Base64.getEncoder().encodeToString(bytes));
        });
    }

    private static String drawJdkAlgorithmBytes(long seed)
    {
        return simulate(seed, () -> {
            try
            {
                SecureRandom sha1prng = SecureRandom.getInstance("SHA1PRNG");
                SecureRandom drbg = SecureRandom.getInstance("DRBG", DrbgParameters.instantiation(128, DrbgParameters.Capability.NONE, null));
                byte[] sha1prngBytes = new byte[32], drbgBytes = new byte[32];
                sha1prng.nextBytes(sha1prngBytes);
                drbg.nextBytes(drbgBytes, DrbgParameters.nextBytes(128, false, null));
                System.setProperty(RESULT_PROPERTY, Base64.getEncoder().encodeToString(sha1prngBytes) + ':'
                                                    + Base64.getEncoder().encodeToString(sha1prng.generateSeed(16)) + ':'
                                                    + Base64.getEncoder().encodeToString(drbgBytes));
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
    }

    private static String generateKeys(long seed)
    {
        return simulate(seed, () -> {
            try
            {
                byte[] keyPair = KeyPairGenerator.getInstance("EC").generateKeyPair().getPrivate().getEncoded();
                byte[] key = KeyGenerator.getInstance("AES").generateKey().getEncoded();
                System.setProperty(RESULT_PROPERTY, Base64.getEncoder().encodeToString(keyPair) + ':'
                                                    + Base64.getEncoder().encodeToString(key));
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
    }

    /** Runs the body in a simulation and returns what it published to RESULT_PROPERTY. */
    private static String simulate(long seed, SerializableRunnable body)
    {
        System.clearProperty(RESULT_PROPERTY);
        try
        {
            Simulator.simulate(seed, PREFIX, body);
            String result = System.getProperty(RESULT_PROPERTY);
            assertNotNull(result, "simulation did not publish its result");
            return result;
        }
        finally
        {
            System.clearProperty(RESULT_PROPERTY);
        }
    }
}
