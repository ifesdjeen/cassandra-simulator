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

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Title: join(thread, Long.MAX_VALUE) on a bound simulated thread returns immediately.
 * Expected: join blocks until the bound thread terminates (as JDK Thread.join does for a huge timeout).
 * Actual: deadlineNanos = nanoTime() + toNanos(Long.MAX_VALUE) overflows negative, so join returns at once.
 * Failure criterion: join returns while the bound thread has not terminated, i.e. assert that after join
 * returns, binding.terminated (or !thread.isAlive()) is true; bug manifests as
 * `expected: terminated=true, actual: terminated=false` (join returned immediately without parking).
 */
public class JoinHugeTimeoutOverflowTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";

    @Test
    void joinWithLongMaxValueWaitsForTermination()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            // HARNESS: simulated thread that sleeps in simulated time, so it is still running when join is called
            AtomicBoolean done = new AtomicBoolean();
            Thread thread = new Thread(() -> {
                try { Thread.sleep(10); } catch (InterruptedException e) { throw new AssertionError(e); }
                done.set(true);
            }, "app");
            // ensure simulated nanoTime() > 0
            try { Thread.sleep(1); } catch (InterruptedException e) { throw new AssertionError(e); }
            assertTrue(System.nanoTime() > 0, "simulated time must be positive");
            thread.start();
            // TRIGGER: huge timeout overflows the deadline
            try { thread.join(Long.MAX_VALUE); } catch (InterruptedException e) { throw new AssertionError(e); }
            // ORACLE: join must not return before the bound thread terminates
            boolean terminated = !thread.isAlive() && done.get();
            assertTrue(terminated, "expected: terminated=true, actual: terminated=" + terminated);
            assertFalse(thread.isAlive());
        });
    }
}
