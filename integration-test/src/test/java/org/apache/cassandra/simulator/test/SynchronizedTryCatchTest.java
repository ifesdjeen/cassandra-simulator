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

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.junit.jupiter.api.Test;

/**
 * Runs synchronized methods whose bodies use try/catch under the simulator, so MonitorMethodTransformer
 * rewrites them and the JVM verifier, enabled by default, checks the exception handlers it emits
 * alongside the ones of the original body.
 */
public class SynchronizedTryCatchTest
{
    static class Guarded
    {
        private int failures;

        synchronized int parse(String text)
        {
            try
            {
                return Integer.parseInt(text);
            }
            catch (NumberFormatException e)
            {
                ++failures;
                return -1;
            }
        }

        synchronized void fail()
        {
            synchronized (this)
            {
                try
                {
                    throw new IllegalStateException("expected");
                }
                finally
                {
                    ++failures;
                }
            }
        }

        static synchronized long recover()
        {
            try
            {
                throw new IllegalArgumentException();
            }
            catch (IllegalArgumentException e)
            {
                return 7L;
            }
        }
    }

    @Test
    void synchronizedMethodsWithTryCatchPassVerification()
    {
        try (Simulator sim = new Simulator(42L, 1.0f, "org/apache/cassandra/simulator/test/"))
        {
            sim.simulate((SerializableRunnable) () -> {
                Guarded guarded = new Guarded();
                if (guarded.parse("12") != 12 || guarded.parse("x") != -1)
                    throw new AssertionError("unexpected parse result");
                try
                {
                    guarded.fail();
                    throw new AssertionError("fail() must throw");
                }
                catch (IllegalStateException expected)
                {
                }
                if (guarded.failures != 2 || Guarded.recover() != 7L)
                    throw new AssertionError("unexpected state");
            });
        }
    }
}
