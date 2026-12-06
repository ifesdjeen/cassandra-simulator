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
import java.util.Base64;
import javax.crypto.KeyGenerator;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Repro: a default SecureRandom cached by the JDK (sun.security.jca.JCAUtil) before the first Simulator
 * is not replaced by SimulatedSecureRandomProvider.install, so KeyGenerator inside simulations keeps
 * drawing OS entropy and two seed-42 runs produce different keys.
 *
 * Must run in a fresh JVM where no Simulator has been built yet: run this class alone.
 */
class SimulatedSecureRandomWarmCacheBeforeSimulatorTest
{
    private static final String RESULT_PROPERTY = SimulatedSecureRandomWarmCacheBeforeSimulatorTest.class.getName() + ".result";

    @Test
    void sameSeedGeneratesSameKeysAfterCacheWarmedBeforeFirstSimulator() throws GeneralSecurityException
    {
        // TRIGGER: fill JCAUtil's cached default SecureRandom outside any Simulator
        KeyGenerator.getInstance("AES").generateKey();
        // HARNESS + ORACLE: same seed => same key bytes
        assertEquals(generateKey(42L), generateKey(42L), "same seed must generate the same keys");
    }

    private static String generateKey(long seed)
    {
        Simulator.simulate(seed, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            try
            {
                System.setProperty(RESULT_PROPERTY, Base64.getEncoder().encodeToString(KeyGenerator.getInstance("AES").generateKey().getEncoded()));
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
        return System.getProperty(RESULT_PROPERTY);
    }
}
