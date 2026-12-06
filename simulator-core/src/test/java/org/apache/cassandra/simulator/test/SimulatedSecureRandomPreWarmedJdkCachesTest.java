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

import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.util.Base64;
import javax.crypto.KeyGenerator;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Repro: SimulatedSecureRandomProvider.install never replaces SecureRandom instances the JDK already cached
 * (here SunJCE.getRandom(), used by the AES KeyGenerator). One AES key generated outside any Simulator fills
 * that cache, after which two seed-42 simulations produce different AES keys and nothing warns.
 * The EC half of the published value is unaffected and stays equal (in-run control).
 *
 * Expected: same seed gives the same keys, or Simulator construction fails loudly.
 * Must run alone in a fresh test JVM (gradle --tests SimulatedSecureRandomPreWarmedJdkCachesTest).
 */
class SimulatedSecureRandomPreWarmedJdkCachesTest
{
    private static final String RESULT = SimulatedSecureRandomPreWarmedJdkCachesTest.class.getName() + ".result";

    @Test
    void sameSeedGeneratesSameKeysAfterJdkCachesFilledBeforeFirstSimulator() throws GeneralSecurityException
    {
        KeyGenerator.getInstance("AES").generateKey(); // TRIGGER: fills SunJCE.getRandom() outside any Simulator

        String a = generateKeys(42L);
        String b = generateKeys(42L);

        assertEquals(a, b, "same seed must generate the same keys");
    }

    private static String generateKeys(long seed)
    {
        System.clearProperty(RESULT);
        Simulator.simulate(seed, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            try
            {
                byte[] ec = KeyPairGenerator.getInstance("EC").generateKeyPair().getPrivate().getEncoded();
                byte[] aes = KeyGenerator.getInstance("AES").generateKey().getEncoded();
                System.setProperty(RESULT, Base64.getEncoder().encodeToString(ec) + ':' + Base64.getEncoder().encodeToString(aes));
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
        String result = System.getProperty(RESULT);
        assertNotNull(result, "simulation did not publish its result");
        return result;
    }
}
