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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.asm.ClassTransformationPolicy;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.testutils.SharedTestState;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that a Simulator built with a policy transforms the classes under each of its prefixes, and only those:
 * a transformed class reads the simulated clock, which starts at epoch 0, while any other class reads the real one.
 */
public class SimulatorTransformationPolicyTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/SimulatorTransformationPolicyTest$";

    static class First
    {
        static long millis() { return System.currentTimeMillis(); }
    }

    static class Second
    {
        static long millis() { return System.currentTimeMillis(); }
    }

    static class Other
    {
        static long millis() { return System.currentTimeMillis(); }
    }

    @BeforeEach
    void reset()
    {
        SharedTestState.reset();
    }

    @Test
    void transformsClassesUnderEachPrefix()
    {
        ClassTransformationPolicy policy = new ClassTransformationPolicy.Default(PREFIX + "First", PREFIX + "Second");
        try (Simulator sim = new Simulator(42L, 0f, true, policy))
        {
            sim.simulate((SerializableRunnable) () -> {
                SharedTestState.value1.set(First.millis());
                SharedTestState.value2.set(Second.millis());
                SharedTestState.eventCount.set(Other.millis() >= TimeUnit.DAYS.toMillis(1) ? 1 : 0);
            });
        }

        assertTrue(SharedTestState.value1.get() < TimeUnit.DAYS.toMillis(1), "class under the first prefix is not transformed");
        assertTrue(SharedTestState.value2.get() < TimeUnit.DAYS.toMillis(1), "class under the second prefix is not transformed");
        assertTrue(SharedTestState.eventCount.get() == 1, "class outside every prefix is transformed");
    }
}
