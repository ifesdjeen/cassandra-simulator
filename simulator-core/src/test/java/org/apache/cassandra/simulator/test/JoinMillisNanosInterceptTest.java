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
 * Title: Thread.join(long,int) is not intercepted, so it returns at once on a simulated application thread.
 * Expected: join(1000, 0) is routed to the simulator's Global join, like join()/join(long), and blocks until
 * run() completes or ~1000ms (simulated) pass.
 * Actual: SimulatorInterceptRules has no (JI)V rule; JDK Thread.join(long,int) sees the never-started
 * application Thread (isAlive()==false) and returns immediately while the carrier still runs run().
 * Failure criterion: join returns at once with runCompleted==false and elapsedMillis < 1000, e.g. assertion
 * `assertTrue(runCompleted.get() || elapsedMs >= 1000)` fails.
 */
public class JoinMillisNanosInterceptTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";

    @Test
    void joinMillisNanosWaits()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> scenario(true));
    }

    @Test
    void controlJoinMillisWaits()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> scenario(false));
    }

    @Test
    void joinZeroZeroWaitsForever()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean runCompleted = new AtomicBoolean();
            Thread t = new Thread(() -> {
                try { Thread.sleep(100); } catch (InterruptedException e) { throw new AssertionError(e); }
                runCompleted.set(true);
            }, "app");
            t.start();
            try { t.join(0, 0); }
            catch (InterruptedException e) { throw new AssertionError(e); }
            assertTrue(runCompleted.get(), "join(0, 0) returned before run() completed");
        });
    }

    @Test
    void joinShortTimeoutReturnsAtDeadline()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean runCompleted = new AtomicBoolean();
            Thread t = new Thread(() -> {
                try { Thread.sleep(100); } catch (InterruptedException e) { throw new AssertionError(e); }
                runCompleted.set(true);
            }, "app");
            t.start();
            long start = System.nanoTime();
            try { t.join(0, 1); }
            catch (InterruptedException e) { throw new AssertionError(e); }
            long elapsedNanos = System.nanoTime() - start;
            assertFalse(runCompleted.get(), "join(0, 1) waited for run()");
            assertTrue(elapsedNanos >= 1_000_000, "join(0, 1) returned before its 1ms deadline: elapsedNanos=" + elapsedNanos);
        });
    }

    private static void scenario(boolean withNanos)
    {
        // HARNESS: application thread whose run() is still busy (simulated sleep) when join is called
        AtomicBoolean runCompleted = new AtomicBoolean();
        Thread t = new Thread(() -> {
            try { Thread.sleep(100); } catch (InterruptedException e) { throw new AssertionError(e); }
            runCompleted.set(true);
        }, "app");
        t.start();
        long start = System.nanoTime();
        // TRIGGER: join(long,int) overload, which has no intercept rule
        try
        {
            if (withNanos) t.join(1000, 0);
            else t.join(1000);
        }
        catch (InterruptedException e) { throw new AssertionError(e); }
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        // ORACLE: join must wait for run() or the timeout
        assertTrue(runCompleted.get() || elapsedMs >= 1000,
                   "join" + (withNanos ? "(JI)" : "(J)") + " returned early: runCompleted=" + runCompleted.get() + " elapsedMs=" + elapsedMs);
    }
}
