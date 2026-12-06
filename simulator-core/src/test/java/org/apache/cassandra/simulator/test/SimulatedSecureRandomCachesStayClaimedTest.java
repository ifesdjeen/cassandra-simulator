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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Once the first Simulator has filled the JDK's cached default SecureRandoms, crypto run between simulations
 * keeps using those instances, so later simulations still start and same seeds still generate the same keys.
 *
 * Must run in a fresh JVM, so the first Simulator here is the one that fills the caches.
 */
@Tag("fresh-jvm")
class SimulatedSecureRandomCachesStayClaimedTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";
    private static final String RESULT_PROPERTY = SimulatedSecureRandomCachesStayClaimedTest.class.getName() + ".result";

    @Test
    void sameSeedGeneratesSameKeysAfterCryptoBetweenSimulations() throws GeneralSecurityException
    {
        new Simulator(42L, PREFIX).close();
        KeyGenerator.getInstance("AES").generateKey();

        assertEquals(generateKey(42L), generateKey(42L), "same seed must generate the same keys");
    }

    private static String generateKey(long seed)
    {
        System.clearProperty(RESULT_PROPERTY);
        Simulator.simulate(seed, PREFIX, (SerializableRunnable) () -> {
            try
            {
                System.setProperty(RESULT_PROPERTY, Base64.getEncoder().encodeToString(KeyGenerator.getInstance("AES").generateKey().getEncoded()));
            }
            catch (GeneralSecurityException e)
            {
                throw new AssertionError(e);
            }
        });
        String result = System.getProperty(RESULT_PROPERTY);
        assertNotNull(result, "simulation did not publish its result");
        return result;
    }
}
