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
import java.security.Security;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The EC twin of SimulatedSecureRandomPreWarmedJdkCachesTest: one EC key pair generated outside any Simulator
 * fills JCAUtil.getSecureRandom() with an OS-seeded instance that install cannot replace, so the Simulator must
 * refuse to start, leaving nothing installed.
 *
 * Must run in a fresh JVM: the pre-warmed cache makes every later Simulator in the JVM refuse to start.
 */
@Tag("fresh-jvm")
class SimulatedSecureRandomWarmCacheBeforeSimulatorTest
{
    @Test
    void simulatorRefusesToStartWhenJdkCacheFilledBeforeInstall() throws GeneralSecurityException
    {
        String strong = Security.getProperty("securerandom.strongAlgorithms");
        KeyPairGenerator.getInstance("EC").generateKeyPair(); // TRIGGER: fills JCAUtil.getSecureRandom() outside any Simulator

        IllegalStateException e = assertThrows(IllegalStateException.class, () -> new Simulator(42L, "org/apache/cassandra/simulator/test/"));
        assertTrue(e.getMessage().contains("JCAUtil.getSecureRandom()"), e.getMessage());
        assertNull(Security.getProvider(SimulatedSecureRandomProvider.NAME));
        assertEquals(strong, Security.getProperty("securerandom.strongAlgorithms"));
    }
}
