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

import java.io.PrintWriter;
import java.io.StringWriter;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.UUID;
import java.util.concurrent.Callable;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Title: Simulator.close() leaves JDK-cached SecureRandoms bound to SimulatedSecureRandomSpi.
 *
 * Issue: SimulatedSecureRandomProvider.install() puts SimulatedProvider first (aliasing NativePRNG/DRBG/SHA1PRNG).
 * JDK holders first created while it is installed (SunJCE's default SecureRandom used by the AES KeyGenerator,
 * JCAUtil's used by the EC KeyPairGenerator, and UUID.Holder.numberGenerator) cache a SecureRandom backed by SimulatedSecureRandomSpi
 * for the life of the JVM. Simulator.close() nulls SimulatedSecureRandomSpi.random and removes the provider,
 * but leaves those cached instances in place.
 *
 * Expected: after close, AES/EC key generation and UUID.randomUUID() use the JDK's own randomness and succeed.
 * Actual: AES generateKey and UUID.randomUUID() throw IllegalStateException("SimulatedPRNG used outside a running
 * Simulator"); EC generateKeyPair throws ProviderException caused by it.
 *
 * Must run in a FRESH JVM (run this class alone):
 *   ./gradlew :simulator-core:freshJvmTest --tests 'org.apache.cassandra.simulator.test.SimulatorCloseKeepsJdkCachedRandomUsableTest'
 *
 * Failure criterion (verbatim):
 * Run in a fresh JVM, with no JCAUtil default SecureRandom or UUID.randomUUID() call before the Simulator opens.
 * Inside Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", body), the body calls
 * KeyPairGenerator.getInstance("EC").generateKeyPair(), KeyGenerator.getInstance("AES").generateKey() and
 * UUID.randomUUID(), all with default randomness. After simulate returns (Simulator closed), in the same JVM and
 * outside any simulator, the test checks: (a) KeyGenerator.getInstance("AES").generateKey() returns a non-null
 * SecretKey with a 16-byte encoding and throws nothing; (b) UUID.randomUUID() returns a non-null version-4 UUID
 * (uuid.version() == 4) and throws nothing; (c) KeyPairGenerator.getInstance("EC").generateKeyPair() returns a
 * non-null KeyPair and throws nothing. The bug reproduces when any of these throws: java.lang.IllegalStateException
 * whose message contains "SimulatedPRNG used outside a running Simulator" (AES generateKey and UUID.randomUUID), or
 * java.security.ProviderException whose cause chain contains an IllegalStateException with message "SimulatedPRNG
 * used outside a running Simulator" (EC generateKeyPair). Each exception must be thrown from
 * SimulatedSecureRandomSpi.engineNextBytes, which must appear in the stack trace. Any other failure, such as an
 * exception raised inside the simulate body or a different message, does not count as a reproduction.
 */
@Tag("fresh-jvm")
class SimulatorCloseKeepsJdkCachedRandomUsableTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";
    private static final String BUG_MESSAGE = "SimulatedPRNG used outside a running Simulator";

    @Test
    void jdkCachedRandomsWorkAfterSimulatorClose()
    {
        // TRIGGER: first default-randomness EC/AES key generation and first real UUID.randomUUID() happen while
        // SimulatedProvider is installed, so the JDK caches SecureRandoms backed by SimulatedSecureRandomSpi.
        try (Simulator sim = new Simulator(42L, PREFIX))
        {
            sim.simulate((SerializableRunnable) () -> {
                try
                {
                    KeyPairGenerator.getInstance("EC").generateKeyPair();
                    KeyGenerator.getInstance("AES").generateKey();
                }
                catch (GeneralSecurityException e)
                {
                    throw new AssertionError(e);
                }
            });
            // test thread is not an InterceptibleThread: falls back to the real UUID.randomUUID() (UUID.Holder)
            UUID.randomUUID();
        } // Simulator.close(): provider removed, SimulatedSecureRandomSpi.random = null

        // HARNESS: same JVM, outside any simulator.
        // ORACLE: each call must succeed with normal JDK randomness.
        assertAll(
            () -> {
                SecretKey key = afterClose("AES generateKey", () -> KeyGenerator.getInstance("AES").generateKey());
                assertNotNull(key);
                assertEquals(16, key.getEncoded().length);
            },
            () -> {
                UUID uuid = afterClose("UUID.randomUUID", UUID::randomUUID);
                assertNotNull(uuid);
                assertEquals(4, uuid.version());
            },
            () -> {
                KeyPair pair = afterClose("EC generateKeyPair", () -> KeyPairGenerator.getInstance("EC").generateKeyPair());
                assertNotNull(pair);
            }
        );
    }

    private static <T> T afterClose(String what, Callable<T> call)
    {
        try
        {
            return call.call();
        }
        catch (Throwable t)
        {
            StringWriter trace = new StringWriter();
            t.printStackTrace(new PrintWriter(trace));
            boolean bug = trace.toString().contains("SimulatedSecureRandomSpi.engineNextBytes")
                          && hasBugCause(t);
            fail((bug ? "BUG: " : "OTHER FAILURE (not the bug): ") + what + " after Simulator.close() threw " + t
                 + (t.getCause() != null ? " caused by " + t.getCause() : ""), t);
            return null;
        }
    }

    private static boolean hasBugCause(Throwable t)
    {
        for (Throwable c = t; c != null; c = c.getCause())
            if (c instanceof IllegalStateException && c.getMessage() != null && c.getMessage().contains(BUG_MESSAGE))
                return true;
        return false;
    }
}
