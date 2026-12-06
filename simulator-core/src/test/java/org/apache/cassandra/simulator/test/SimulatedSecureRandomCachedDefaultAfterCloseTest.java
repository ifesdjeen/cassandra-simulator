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

import javax.crypto.KeyGenerator;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * Repro: SunJCE's cached default SecureRandom (SunJCE.SecureRandomHolder), first filled while
 * SimulatedSecureRandomProvider is installed, stays SimulatedSecureRandomSpi-backed after close(), so the
 * next AES generateKey() threw IllegalStateException("SimulatedPRNG used outside a running Simulator").
 * Must run in a fresh JVM (run this class alone).
 */
@Tag("fresh-jvm")
class SimulatedSecureRandomCachedDefaultAfterCloseTest
{
    @Test
    void aesKeyGenerationWorksAfterProviderClose() throws Exception
    {
        // TRIGGER: first fill of the SunJCE default happens inside install/close
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        KeyGenerator.getInstance("AES").generateKey();
        c.close();

        // ORACLE: outside any simulation, AES key generation must not throw
        assertDoesNotThrow(() -> KeyGenerator.getInstance("AES").generateKey(),
                           "AES generateKey after SimulatedSecureRandomProvider close()");
    }
}
