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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.testutils.SharedTestState;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that System.nanoTime and System.currentTimeMillis in transformed classes read simulated time,
 * and that a timed park ends at its deadline in simulated time rather than after waiting in real time.
 * The Simulator starts its simulated epoch at 0, far from the real clock.
 */
public class SystemClockTest
{
    private static final long PARK_NANOS = TimeUnit.HOURS.toNanos(1);

    @BeforeEach
    void reset()
    {
        SharedTestState.reset();
    }

    @Test
    void systemClockReadsSimulatedTime()
    {
        SharedTestState.value1.set(-1L);
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> SharedTestState.value1.set(System.currentTimeMillis()));
        long millis = SharedTestState.value1.get();
        assertTrue(millis >= 0 && millis < TimeUnit.DAYS.toMillis(1), "currentTimeMillis is not simulated: " + millis);
    }

    @Test
    void timedParkEndsAtSimulatedDeadline()
    {
        long realStart = System.nanoTime();
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            SharedTestState.value1.set(System.nanoTime());
            LockSupport.parkNanos(PARK_NANOS);
            SharedTestState.value2.set(System.nanoTime());
        });
        long realElapsed = System.nanoTime() - realStart;

        assertTrue(realElapsed < PARK_NANOS, "park waited in real time");
        assertEquals(PARK_NANOS, SharedTestState.value2.get() - SharedTestState.value1.get(), "park must end at its simulated deadline");
    }
}
