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

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Title: Thread.join(long,int) is not intercepted in simulator-transformed code.
 * Expected: t.join(10_000L, 1) waits in simulated time until run() returns, like join() and join(long).
 * Actual: no rule matches join(JI)V; the JDK join sees a never-really-started (NEW) Thread and returns at once.
 * Failure criterion: assertTrue(finished), meaning finished == true when t.join(long,int) returns, the same as
 * with t.join() and t.join(10_000L). Bug: finished == false. Control: t.join(10_000L) gives finished == true.
 */
public class ThreadJoinMillisNanosNotInterceptedTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";
    static volatile boolean finished;

    @Test
    void joinMillisNanosWaitsForRun()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> scenario(true));
    }

    @Test
    void controlJoinMillisWaitsForRun()
    {
        Simulator.simulate(42L, PREFIX, (SerializableRunnable) () -> scenario(false));
    }

    private static void scenario(boolean withNanos)
    {
        // HARNESS: Simulator.simulate runs this body as transformed code; run() sleeps in simulated time
        finished = false;
        Thread t = new Thread(() -> {
            try { Thread.sleep(100); } catch (InterruptedException e) { throw new AssertionError(e); }
            finished = true;
        }, "app");
        t.start();
        // TRIGGER: join(JI)V has no intercept rule
        try { if (withNanos) t.join(10_000L, 1); else t.join(10_000L); }
        catch (InterruptedException e) { throw new AssertionError(e); }
        // ORACLE: run() must have finished when join returns
        boolean seen = finished;
        assertTrue(seen, "join" + (withNanos ? "(long,int)" : "(long)") + " returned before run() finished: finished=" + seen);
    }
}
