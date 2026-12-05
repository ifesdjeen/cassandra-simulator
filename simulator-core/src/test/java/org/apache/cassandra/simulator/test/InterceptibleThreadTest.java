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
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.simulator.Simulator;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptibleThread;
import org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that threads created inside the ASM-transformed classloader are
 * run on {@link InterceptibleThread} carriers, confirming full instrumentation.
 * Transformed code sees the application thread from Thread.currentThread(), so the carrier is
 * checked through ifIntercepted(), which is not transformed.
 */
public class InterceptibleThreadTest
{
    @Test
    void spawnedThreadIsInterceptible()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            boolean[] isInterceptible = { false };
            CountDownLatch done = new CountDownLatch(1);

            new Thread(() -> {
                isInterceptible[0] = InterceptorOfGlobalMethods.Global.ifIntercepted() != null;
                done.countDown();
            }, "check").start();

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertTrue(isInterceptible[0], "thread started via ASM-intercepted Thread.start() must be InterceptibleThread");
        });
    }

    @Test
    void allSpawnedThreadsAreInterceptible()
    {
        int n = 8;
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            AtomicInteger intercepted = new AtomicInteger(0);
            CountDownLatch done = new CountDownLatch(n);

            for (int i = 0; i < n; i++)
            {
                new Thread(() -> {
                    if (InterceptorOfGlobalMethods.Global.ifIntercepted() != null)
                        intercepted.incrementAndGet();
                    done.countDown();
                }, "t-" + i).start();
            }

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            assertEquals(n, intercepted.get(), "all spawned threads must be InterceptibleThread");
        });
    }
}
