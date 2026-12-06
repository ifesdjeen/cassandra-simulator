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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.testutils.SharedTestState;
import org.apache.cassandra.simulator.systems.InterceptibleThread;
import org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Empirically verifies which execution mechanisms are intercepted by the simulator.
 *
 * Thread.start() inside a simulation body IS intercepted: the ASM transformer
 * rewrites Thread.start() call sites to Global.start(Thread), which re-runs the body
 * on a fresh InterceptibleThread.
 *
 * Executors.newFixedThreadPool() and Executors.newSingleThreadExecutor() inside a
 * simulation body ARE intercepted: the ASM transformer rewrites those call sites
 * (via FactoryMethod rules registered as simulator defaults) so tasks run on
 * InterceptibleThread instances under scheduler control.
 *
 * An executor created outside the simulation body is NOT intercepted: the call site
 * is in test-harness code that the ASM transformer never touches.
 */
public class ExecutorServiceInterceptTest
{
    @BeforeEach
    void reset() { SharedTestState.reset(); }

    @Test
    void threadStart_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            AtomicBoolean isInterceptible = new AtomicBoolean(false);
            CountDownLatch done = new CountDownLatch(1);

            new Thread(() -> {
                isInterceptible.set(InterceptorOfGlobalMethods.Global.ifIntercepted() != null);
                done.countDown();
            }, "probe").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertTrue(isInterceptible.get(),
                       "Thread.start() is rewritten by ASM transformer: the spawned thread must be an InterceptibleThread");
        });
    }

    @Test
    void executorService_outsideSimBody_isNotIntercepted() throws Exception
    {
        AtomicBoolean isInterceptible = new AtomicBoolean(true);
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (Simulator sim = new Simulator(42L, "org/apache/cassandra/simulator/test/"))
        {
            try
            {
                Future<?> f = exec.submit(() ->
                    isInterceptible.set(Thread.currentThread() instanceof InterceptibleThread));
                f.get();
            }
            finally
            {
                exec.shutdown();
            }
        }

        assertFalse(isInterceptible.get(),
                    "executor created outside the sim body runs tasks on plain OS threads");
    }

    @Test
    void executorService_insideSimBody_isIntercepted()
    {
        // SharedTestState fields are in the shared (system) classloader, so writes
        // from inside the sim body - which runs in the instance classloader - are
        // immediately visible to the outer test thread.
        // threadRan: 0 = not yet, 1 = ran on plain Thread, 2 = ran on InterceptibleThread
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ExecutorService exec = Executors.newSingleThreadExecutor();
            exec.submit(() -> {
                boolean intercepted = Thread.currentThread() instanceof InterceptibleThread;
                SharedTestState.threadRan.set(intercepted ? 2 : 1);
            });
            exec.shutdown();
        });

        assertEquals(2, SharedTestState.threadRan.get(),
                     "executor created inside the sim body runs tasks on InterceptibleThread: " +
                     "Executors.newSingleThreadExecutor() is redirected by the ASM transformer to a simulated executor");
    }

    @Test
    void newFixedThreadPool_insideSimBody_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ExecutorService exec = Executors.newFixedThreadPool(2);
            exec.submit(() -> {
                boolean intercepted = Thread.currentThread() instanceof InterceptibleThread;
                SharedTestState.threadRan.set(intercepted ? 2 : 1);
            });
            exec.shutdown();
        });

        assertEquals(2, SharedTestState.threadRan.get(),
                     "Executors.newFixedThreadPool() inside the sim body must be redirected to a simulated executor");
    }

    @Test
    void newCachedThreadPool_insideSimBody_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ExecutorService exec = Executors.newCachedThreadPool();
            exec.submit(() -> {
                boolean intercepted = Thread.currentThread() instanceof InterceptibleThread;
                SharedTestState.threadRan.set(intercepted ? 2 : 1);
            });
            exec.shutdown();
        });

        assertEquals(2, SharedTestState.threadRan.get(),
                     "Executors.newCachedThreadPool() inside the sim body must be redirected to a simulated executor");
    }

    @Test
    void newScheduledThreadPool_insideSimBody_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ScheduledExecutorService exec = Executors.newScheduledThreadPool(2);
            exec.schedule(() -> {
                boolean intercepted = Thread.currentThread() instanceof InterceptibleThread;
                SharedTestState.threadRan.set(intercepted ? 2 : 1);
            }, 0, TimeUnit.MILLISECONDS);
            exec.shutdown();
        });

        assertEquals(2, SharedTestState.threadRan.get(),
                     "Executors.newScheduledThreadPool() inside the sim body must be redirected to a simulated executor");
    }

    @Test
    void newSingleThreadScheduledExecutor_insideSimBody_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor();
            exec.schedule(() -> {
                boolean intercepted = Thread.currentThread() instanceof InterceptibleThread;
                SharedTestState.threadRan.set(intercepted ? 2 : 1);
            }, 100, TimeUnit.MILLISECONDS);
            exec.shutdown();
        });

        assertEquals(2, SharedTestState.threadRan.get(),
                     "Executors.newSingleThreadScheduledExecutor() inside the sim body must be redirected to a simulated executor");
    }

    @Test
    void scheduledExecutor_tasksRunInDelayOrder()
    {
        // Schedule two tasks with different delays; assert the shorter-delay task runs first.
        // eventCount is a shared sequence counter; threadRan records when the 100ms task ran,
        // parkCount records when the 200ms task ran.
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor();
            exec.schedule(() -> SharedTestState.threadRan.set(SharedTestState.eventCount.incrementAndGet()),
                          100, TimeUnit.MILLISECONDS);
            exec.schedule(() -> SharedTestState.parkCount.set(SharedTestState.eventCount.incrementAndGet()),
                          200, TimeUnit.MILLISECONDS);
            exec.shutdown();
        });

        assertEquals(1, SharedTestState.threadRan.get(), "100 ms task must run first");
        assertEquals(2, SharedTestState.parkCount.get(), "200 ms task must run second");
    }

    // ThreadFactory overloads: the factory arg is dropped; tasks still run on InterceptibleThread.

    @Test
    void newSingleThreadExecutor_withThreadFactory_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ThreadFactory factory = r -> new Thread(r, "custom");
            ExecutorService exec = Executors.newSingleThreadExecutor(factory);
            exec.submit(() -> SharedTestState.threadRan.set(
                    Thread.currentThread() instanceof InterceptibleThread ? 2 : 1));
            exec.shutdown();
        });
        assertEquals(2, SharedTestState.threadRan.get(),
                     "ThreadFactory overload of newSingleThreadExecutor must be intercepted (factory dropped)");
    }

    @Test
    void newFixedThreadPool_withThreadFactory_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ThreadFactory factory = r -> new Thread(r, "custom");
            ExecutorService exec = Executors.newFixedThreadPool(2, factory);
            exec.submit(() -> SharedTestState.threadRan.set(
                    Thread.currentThread() instanceof InterceptibleThread ? 2 : 1));
            exec.shutdown();
        });
        assertEquals(2, SharedTestState.threadRan.get(),
                     "ThreadFactory overload of newFixedThreadPool must be intercepted (factory dropped)");
    }

    @Test
    void newCachedThreadPool_withThreadFactory_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ThreadFactory factory = r -> new Thread(r, "custom");
            ExecutorService exec = Executors.newCachedThreadPool(factory);
            exec.submit(() -> SharedTestState.threadRan.set(
                    Thread.currentThread() instanceof InterceptibleThread ? 2 : 1));
            exec.shutdown();
        });
        assertEquals(2, SharedTestState.threadRan.get(),
                     "ThreadFactory overload of newCachedThreadPool must be intercepted (factory dropped)");
    }

    @Test
    void newScheduledThreadPool_withThreadFactory_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ThreadFactory factory = r -> new Thread(r, "custom");
            ScheduledExecutorService exec = Executors.newScheduledThreadPool(2, factory);
            exec.schedule(() -> SharedTestState.threadRan.set(
                    Thread.currentThread() instanceof InterceptibleThread ? 2 : 1),
                    0, TimeUnit.MILLISECONDS);
            exec.shutdown();
        });
        assertEquals(2, SharedTestState.threadRan.get(),
                     "ThreadFactory overload of newScheduledThreadPool must be intercepted (factory dropped)");
    }

    @Test
    void newSingleThreadScheduledExecutor_withThreadFactory_isIntercepted()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            ThreadFactory factory = r -> new Thread(r, "custom");
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(factory);
            exec.schedule(() -> SharedTestState.threadRan.set(
                    Thread.currentThread() instanceof InterceptibleThread ? 2 : 1),
                    0, TimeUnit.MILLISECONDS);
            exec.shutdown();
        });
        assertEquals(2, SharedTestState.threadRan.get(),
                     "ThreadFactory overload of newSingleThreadScheduledExecutor must be intercepted (factory dropped)");
    }
}


