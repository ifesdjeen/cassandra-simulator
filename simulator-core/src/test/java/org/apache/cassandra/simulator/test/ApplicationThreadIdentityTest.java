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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptibleThread;
import org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods;
import org.apache.cassandra.simulator.testutils.SharedTestState;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transformed code sees the Thread it started as the current thread, and Thread methods called on it
 * act on the InterceptibleThread carrier that runs it.
 */
public class ApplicationThreadIdentityTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";

    @BeforeEach
    void reset() { SharedTestState.reset(); }

    @Test
    void currentThreadIsTheApplicationThreadInsideItsRun()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            assertTrue(Thread.currentThread() instanceof InterceptibleThread, "a simulate body runs on its carrier");

            Thread[] seen = new Thread[1];
            Thread thread = new Thread(() -> seen[0] = Thread.currentThread(), "app");
            thread.start();
            join(thread);
            assertSame(thread, seen[0]);

            ExecutorService executor = Executors.newSingleThreadExecutor();
            try
            {
                assertTrue(executor.submit(() -> Thread.currentThread() instanceof InterceptibleThread).get(),
                           "an executor task runs on its carrier");
            }
            catch (Exception e)
            {
                throw new AssertionError(e);
            }
            executor.shutdown();
        });
    }

    @Test
    void joinWaitsForRunAndWakesEveryJoiner()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean ran = new AtomicBoolean();
            AtomicInteger woken = new AtomicInteger();
            Thread thread = new Thread(() -> { sleep(10); ran.set(true); }, "app");
            Thread[] joiners = new Thread[2];
            for (int i = 0; i < joiners.length; i++)
            {
                joiners[i] = new Thread(() -> {
                    join(thread);
                    assertTrue(ran.get());
                    woken.incrementAndGet();
                }, "joiner-" + i);
                joiners[i].start();
            }
            thread.start();
            join(thread);
            assertTrue(ran.get());
            for (Thread joiner : joiners)
                join(joiner);
            assertEquals(joiners.length, woken.get());
        });
    }

    @Test
    void timedJoinReturnsAtItsSimulatedDeadline()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean release = new AtomicBoolean();
            Thread thread = new Thread(() -> { while (!release.get()) LockSupport.park(); }, "app");
            thread.start();

            long start = System.nanoTime();
            try { thread.join(100); } catch (InterruptedException e) { throw new AssertionError(e); }
            assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(100));
            assertTrue(thread.isAlive());

            release.set(true);
            LockSupport.unpark(thread);
            join(thread);
        });
    }

    @Test
    void stateFollowsTheCarrier()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean release = new AtomicBoolean();
            InterceptibleThread[] carrier = new InterceptibleThread[1];
            Thread thread = new Thread(() -> {
                carrier[0] = InterceptorOfGlobalMethods.Global.ifIntercepted();
                while (!release.get()) LockSupport.park();
            }, "app");

            assertEquals(Thread.State.NEW, thread.getState());
            assertFalse(thread.isAlive());

            thread.start();
            while (carrier[0] == null)
                sleep(1);
            assertEquals(carrier[0].getState(), thread.getState());
            assertTrue(thread.isAlive());

            release.set(true);
            LockSupport.unpark(thread);
            join(thread);
            assertEquals(Thread.State.TERMINATED, thread.getState());
            assertFalse(thread.isAlive());
        });
    }

    @Test
    void interruptSetsTheCarrierFlag()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean interrupted = new AtomicBoolean();
            Thread thread = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted())
                    LockSupport.park();
                interrupted.set(true);
            }, "app");
            thread.start();
            thread.interrupt();
            join(thread);
            assertTrue(interrupted.get());
        });
    }

    @Test
    void unparkWakesTheCarrier()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            AtomicBoolean release = new AtomicBoolean();
            Thread thread = new Thread(() -> { while (!release.get()) LockSupport.park(); }, "app");
            thread.start();
            sleep(10);

            release.set(true);
            LockSupport.unpark(thread);
            try { thread.join(1000); } catch (InterruptedException e) { throw new AssertionError(e); }
            assertFalse(thread.isAlive(), "unpark of the application thread must reach its carrier");
        });
    }

    static class SubclassedThread extends Thread
    {
        SubclassedThread(Runnable run)
        {
            super(run, "subclassed");
        }
    }

    @Test
    void subclassTypedReceiverIsNotRedirected()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            SubclassedThread thread = new SubclassedThread(() -> {});
            ((Thread) thread).start();
            join(thread);
            assertEquals(Thread.State.TERMINATED, ((Thread) thread).getState());
            assertEquals(Thread.State.NEW, thread.getState(), "the JDK sees an application thread that never started");
        });
    }

    @Test
    void redirectsOnAPlainThreadCallTheJdk() throws InterruptedException
    {
        try (Simulator ignore = new Simulator(42L, PREFIX))
        {
            assertSame(Thread.currentThread(), InterceptorOfGlobalMethods.Global.currentThread());

            Thread thread = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted())
                    LockSupport.park();
            });
            assertEquals(Thread.State.NEW, InterceptorOfGlobalMethods.Global.getState(thread));
            thread.start();
            assertTrue(InterceptorOfGlobalMethods.Global.isAlive(thread));
            InterceptorOfGlobalMethods.Global.interrupt(thread);
            assertTrue(InterceptorOfGlobalMethods.Global.isInterrupted(thread));
            InterceptorOfGlobalMethods.Global.join(thread);
            assertEquals(Thread.State.TERMINATED, InterceptorOfGlobalMethods.Global.getState(thread));
        }
    }

    @Test
    void secondSimulatorStartsWithNoBoundThreads()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            Thread thread = new Thread(() -> {}, "app");
            thread.start();
            join(thread);
            assertEquals(Thread.State.TERMINATED, thread.getState());
            SharedTestState.thread.set(thread);
        });
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> {
            Thread thread = SharedTestState.thread.get();
            assertNotNull(thread);
            assertEquals(Thread.State.NEW, thread.getState(), "the thread was bound only in the first simulator");
        });
    }

    private static void join(Thread thread)
    {
        try { thread.join(); } catch (InterruptedException e) { throw new AssertionError(e); }
    }

    private static void sleep(long millis)
    {
        try { Thread.sleep(millis); } catch (InterruptedException e) { throw new AssertionError(e); }
    }
}
