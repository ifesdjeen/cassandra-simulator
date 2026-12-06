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

import java.security.Security;
import java.util.UUID;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;

import static org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider.NAME;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Closing a Simulator leaves the JDK-cached default SecureRandom (UUID.Holder.numberGenerator), first built
 * while SimulatedProvider was installed, wired to SimulatedSecureRandomSpi. After close, UUID.randomUUID()
 * throws IllegalStateException("SimulatedPRNG used outside a running Simulator") from
 * SimulatedSecureRandomSpi.engineNextBytes instead of using normal JDK randomness.
 *
 * Must run in a fresh JVM (run this class alone) so the JDK cache is first filled inside the Simulator.
 */
@Tag("fresh-jvm")
class SimulatorCloseLeavesCachedSecureRandomTest
{
    @Test
    void uuidWorksAfterSimulatorClose()
    {
        // TRIGGER: UUID.Holder caches its SecureRandom while SimulatedProvider is installed
        try (Simulator ignore = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            UUID.randomUUID();
        }

        // ORACLE: provider removed, yet the cached SecureRandom still uses the simulated SPI
        assertNull(Security.getProvider(NAME), "SimulatedProvider still installed after close");
        assertDoesNotThrow(() -> UUID.randomUUID(), "UUID.randomUUID after Simulator.close()");
    }
}
