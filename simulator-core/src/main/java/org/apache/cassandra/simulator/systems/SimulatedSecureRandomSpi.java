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

package org.apache.cassandra.simulator.systems;

import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.SecureRandomSpi;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.cassandra.simulator.RandomSource;

/**
 * SecureRandom engine drawing from the running Simulator's RandomSource on simulated threads, so randomness
 * drawn inside the untransformed JDK (TLS, key generation) depends only on the simulation seed.
 *
 * The JDK caches default SecureRandom instances for the life of the JVM, so an instance outlives the
 * simulation it was created in. Each draw is therefore routed by its caller: only an intercepting
 * InterceptibleThread outside deterministic evaluation draws from the simulation's RandomSource, and does
 * so in the order the simulation schedules it. Every other caller, during a simulation or after it, gets
 * real randomness from SUN's NativePRNG, so it neither shifts the seed's replay nor fails.
 *
 * Those caches must be first filled while SimulatedProvider is installed, which
 * SimulatedSecureRandomProvider.install enforces; an instance cached earlier never reaches this class.
 */
public class SimulatedSecureRandomSpi extends SecureRandomSpi
{
    // Read on every draw rather than captured at construction, so an instance created in an earlier
    // simulation uses the current one; null while no Simulator runs, which is an error on a simulated thread
    static volatile RandomSource random;

    // Counts every draw however it is routed, so install can tell whether a JDK cache reaches this class
    static final AtomicLong draws = new AtomicLong();

    @Override
    protected void engineSetSeed(byte[] seed)
    {
        // ignored: the simulation seed alone determines the bytes
    }

    @Override
    protected void engineNextBytes(byte[] bytes)
    {
        draws.incrementAndGet();
        fill(bytes);
    }

    @Override
    protected byte[] engineGenerateSeed(int numBytes)
    {
        draws.incrementAndGet();
        return draw(numBytes);
    }

    static byte[] draw(int numBytes)
    {
        if (!isSimulated(Thread.currentThread()))
            return Real.INSTANCE.generateSeed(numBytes);

        byte[] bytes = new byte[numBytes];
        fill(bytes);
        return bytes;
    }

    static void fill(byte[] bytes)
    {
        Thread current = Thread.currentThread();
        if (!isSimulated(current))
        {
            Real.INSTANCE.nextBytes(bytes);
            return;
        }

        if (((InterceptibleThread) current).isEvaluationDeterministic())
        {
            // must not perturb the shared RandomSource; deterministic like InterceptingGlobalMethods.randomSeed
            new Random(current.getName().hashCode()).nextBytes(bytes);
            return;
        }

        RandomSource random = SimulatedSecureRandomSpi.random;
        if (random == null)
            throw new IllegalStateException(SimulatedSecureRandomProvider.ALGORITHM + " used outside a running Simulator");

        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) random.uniform(0, 256);
    }

    private static boolean isSimulated(Thread thread)
    {
        return thread instanceof InterceptibleThread && ((InterceptibleThread) thread).isIntercepting();
    }

    // Created on first use by a caller the simulation does not schedule
    private static final class Real
    {
        static final SecureRandom INSTANCE = create();

        private static SecureRandom create()
        {
            try
            {
                // name the provider: NativePRNG alone resolves to SimulatedProvider while it is installed.
                // Not DRBG: its first seeding calls new Random(), which a running Simulator rejects off its threads
                return SecureRandom.getInstance("NativePRNG", "SUN");
            }
            catch (GeneralSecurityException e)
            {
                throw new IllegalStateException(e);
            }
        }
    }
}
