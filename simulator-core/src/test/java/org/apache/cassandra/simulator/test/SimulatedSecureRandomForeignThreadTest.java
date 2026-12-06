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

import java.security.SecureRandom;
import java.util.Base64;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * SimulatedSecureRandomSpi.engineNextBytes drew from the Simulator's shared RandomSource on any thread,
 * so SecureRandom bytes drawn on a non-InterceptibleThread (the JUnit thread, or any plain Thread) shifted
 * the simulated output.
 */
class SimulatedSecureRandomForeignThreadTest
{
    private static final String RESULT = "SimulatedSecureRandomForeignThreadTest.result";

    @Test
    void testThreadDrawDoesNotAdvanceSimulationRandom() throws InterruptedException
    {
        assertEquals(run(0, false), run(0, false), "same seed with no foreign draw must replay identically");
        assertEquals(run(0, false), run(16, false), "SecureRandom draws from a non-InterceptibleThread must not advance the simulation's RandomSource");
    }

    @Test
    void plainThreadDrawDoesNotAdvanceSimulationRandom() throws InterruptedException
    {
        assertEquals(run(0, false), run(16, true), "SecureRandom draws from a plain Thread must not advance the simulation's RandomSource");
    }

    private static String run(int n, boolean onPlainThread) throws InterruptedException
    {
        System.clearProperty(RESULT);
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            // TRIGGER: draw on a non-InterceptibleThread while the Simulator is open
            Runnable draw = () -> new SecureRandom().nextBytes(new byte[n]);
            if (onPlainThread)
            {
                Thread thread = new Thread(draw);
                thread.start();
                thread.join();
            }
            else
            {
                draw.run();
            }
            sim.simulate((SerializableRunnable) () -> {
                byte[] b = new byte[32];
                new SecureRandom().nextBytes(b);
                System.setProperty(RESULT, Base64.getEncoder().encodeToString(b));
            });
        }
        String result = System.getProperty(RESULT);
        assertNotNull(result, "simulation did not publish its result");
        return result;
    }
}
