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

package org.apache.cassandra.simulator.testutils;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Shared mutable state for step-by-step simulator tests.
 *
 * This class lives outside {@code org.apache.cassandra.simulator.test} so that
 * Simulator delegates its loading to the shared classloader. Instrumented code and
 * the test harness therefore access the same static fields across the classloader boundary.
 *
 * Usage:
 *
 *     SharedTestState.reset();   // in @BeforeEach
 *     // ... run simulation steps ...
 *     assertEquals(1, SharedTestState.threadRan.get());
 */
public class SharedTestState
{
    /** Incremented by a simulated "worker" thread when it executes. */
    public static final AtomicInteger threadRan   = new AtomicInteger(0);

    /** Incremented by a simulated thread just before it parks. */
    public static final AtomicInteger parkCount   = new AtomicInteger(0);

    /** Incremented by a simulated thread just after it returns from park. */
    public static final AtomicInteger unparkCount = new AtomicInteger(0);

    /** General-purpose counter for tests that just need "did X happen". */
    public static final AtomicInteger eventCount  = new AtomicInteger(0);

    /** General-purpose values for transferring exact long results across the classloader boundary. */
    public static final AtomicLong value1 = new AtomicLong(0);
    public static final AtomicLong value2 = new AtomicLong(0);

    /** Transfers a thread object from one simulation to a later one. */
    public static final AtomicReference<Thread> thread = new AtomicReference<>();

    /** Reset all counters.  Call from {@code @BeforeEach}. */
    public static void reset()
    {
        threadRan.set(0);
        parkCount.set(0);
        unparkCount.set(0);
        eventCount.set(0);
        value1.set(0);
        value2.set(0);
        thread.set(null);
    }
}
