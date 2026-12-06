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

import java.security.KeyPairGenerator;
import java.security.Security;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Title: EC key generation outside a simulation fails after SimulatedSecureRandomProvider's Closeable runs.
 *
 * Issue: install(RandomSource) puts SimulatedProvider first and sets SimulatedSecureRandomSpi.random.
 * The JDK caches its default SecureRandom (sun.security.jca.JCAUtil) for the life of the JVM; when it is
 * first created while the provider is installed it stays bound to SimulatedSecureRandomSpi. The Closeable
 * nulls random and removes the provider but cannot rebind the cached instance.
 *
 * Expected: after close, Security.getProvider("SimulatedProvider") == null and a second EC
 * generateKeyPair() succeeds using normal JDK randomness.
 * Actual: java.security.ProviderException caused by
 * java.lang.IllegalStateException: SimulatedPRNG used outside a running Simulator.
 *
 * Failure criterion (verbatim): Run in a fresh JVM, as a test class run alone or in a forked JVM, in which
 * nothing has used default SecureRandom/JCAUtil before the trigger. Steps: Closeable c =
 * SimulatedSecureRandomProvider.install(new RandomSource.Default()); KeyPairGenerator.getInstance("EC").generateKeyPair();
 * c.close(); then assert Security.getProvider("SimulatedProvider") == null (expected null). Then
 * assertDoesNotThrow(() -> KeyPairGenerator.getInstance("EC").generateKeyPair()). Expected: the second
 * generateKeyPair() returns a non-null KeyPair using normal JDK randomness. Buggy outcome to match:
 * java.security.ProviderException whose cause chain contains java.lang.IllegalStateException with a message
 * containing "SimulatedPRNG used outside a running Simulator", thrown from SimulatedSecureRandomSpi.engineNextBytes.
 * A failure that is any other exception, or that happens while the provider is still installed, does not
 * count as reproducing this bug.
 *
 * Must run in a fresh JVM: run this class alone (gradle --tests forks a new test JVM).
 */
@Tag("fresh-jvm")
class SimulatedSecureRandomEcKeygenAfterCloseTest
{
    @Test
    void ecKeyGenerationWorksAfterProviderClose() throws Exception
    {
        // TRIGGER: the JCAUtil default SecureRandom is first created while SimulatedProvider is installed
        Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
        KeyPairGenerator.getInstance("EC").generateKeyPair();
        c.close();

        // HARNESS: plain JUnit 5 test, run alone in a fresh Gradle-forked test JVM
        // ORACLE: provider is gone, and default-randomness EC keygen must work outside any simulation
        assertNull(Security.getProvider(SimulatedSecureRandomProvider.NAME));
        assertDoesNotThrow(() -> KeyPairGenerator.getInstance("EC").generateKeyPair(),
                           "EC generateKeyPair after SimulatedSecureRandomProvider close()");
    }
}
