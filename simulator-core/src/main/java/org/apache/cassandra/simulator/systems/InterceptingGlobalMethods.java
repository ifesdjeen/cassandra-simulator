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

package org.apache.cassandra.simulator.systems;

import java.lang.System.Logger;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.systems.InterceptedWait.CaptureSites.Capture;

import static org.apache.cassandra.simulator.SimulatorProperties.TEST_SIMULATOR_DETERMINISM_CHECK;
import static org.apache.cassandra.simulator.SimulatorUtils.failWithOOM;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Kind.NEMESIS;
import static org.apache.cassandra.simulator.systems.InterceptedWait.Kind.PRE_IO;
import static org.apache.cassandra.simulator.systems.NonInterceptible.Permit.OPTIONAL;
import static org.apache.cassandra.simulator.systems.NonInterceptible.Permit.REQUIRED;

@PerClassLoader
public class InterceptingGlobalMethods extends InterceptingMonitors implements InterceptorOfGlobalMethods
{
    private static final boolean isDeterminismCheckStrict = TEST_SIMULATOR_DETERMINISM_CHECK.convert(name -> "strict".equals(name));

    private final LongConsumer onThreadLocalRandomCheck;
    private final Capture capture;
    private int uniqueUuidCounter = 0;
    private final Consumer<Throwable> onUncaughtException;
    private InterceptingExecutorFactory executorFactory;
    private final AtomicInteger poolCounter = new AtomicInteger();

    public InterceptingGlobalMethods(Capture capture, LongConsumer onThreadLocalRandomCheck, Consumer<Throwable> onUncaughtException, RandomSource random)
    {
        super(random);
        this.capture = capture.any() ? capture : null;
        this.onThreadLocalRandomCheck = onThreadLocalRandomCheck;
        this.onUncaughtException = onUncaughtException;
    }

    public void setExecutorFactory(InterceptingExecutorFactory executorFactory)
    {
        this.executorFactory = executorFactory;
    }

    @Override
    public void startThread(Thread thread)
    {
        Thread current = Thread.currentThread();
        if (!(current instanceof InterceptibleThread) || !((InterceptibleThread) current).isIntercepting())
        {
            thread.start();
            return;
        }

        InterceptibleThread cast = (InterceptibleThread) current;
        cast.observe(ObservableAction.Kind.THREAD_STARTED, thread, null);
        executorFactory.startThread(thread.getName(), thread,
                                    InterceptingExecutorFactory.SystemThreadTag.NON_DAEMON,
                                    InterceptingExecutorFactory.SimulatorThreadTag.JOB);
    }

    @Override
    public ExecutorService newFixedThreadPool(int threads)
    {
        return executorFactory.pooled("jdk-pool-" + poolCounter.getAndIncrement(), threads);
    }

    @Override
    public ExecutorService newSingleThreadExecutor()
    {
        return executorFactory.pooled("jdk-single-" + poolCounter.getAndIncrement(), 1);
    }

    @Override
    public ExecutorService newCachedThreadPool()
    {
        return executorFactory.sequential("jdk-cached-" + poolCounter.getAndIncrement());
    }

    @Override
    public ScheduledExecutorService newScheduledThreadPool(int threads)
    {
        return (ScheduledExecutorService) executorFactory.sequential("jdk-scheduled-" + poolCounter.getAndIncrement());
    }

    @Override
    public ScheduledExecutorService newSingleThreadScheduledExecutor()
    {
        return (ScheduledExecutorService) executorFactory.sequential("jdk-single-scheduled-" + poolCounter.getAndIncrement());
    }

    @Override
    public InterceptedWait.CaptureSites captureWaitSite(Thread thread)
    {
        if (capture == null)
            return null;

        return new InterceptedWait.CaptureSites(thread, capture);
    }

    @Override
    public InterceptibleThread ifIntercepted()
    {
        Thread thread = Thread.currentThread();
        if (thread instanceof InterceptibleThread)
        {
            InterceptibleThread interceptibleThread = (InterceptibleThread) thread;
            if (interceptibleThread.isIntercepting())
                return interceptibleThread;
        }

        if (NonInterceptible.isPermitted())
            return null;

        if (!disabled)
        {
            logger().log(Logger.Level.ERROR, "Caught a non-intercepted thread! " + thread, new RuntimeException());
            throw failWithOOM();
        }

        return null;
    }

    @Override
    public void uncaughtException(Thread thread, Throwable throwable)
    {
        onUncaughtException.accept(throwable);
    }

    @Override
    public void nemesis(float chance)
    {
        InterceptibleThread thread = ifIntercepted();
        if (thread == null || thread.isEvaluationDeterministic() || !random.decide(chance))
            return;

        thread.observe(ObservableAction.Kind.NEMESIS_CAPTURED);
        InterceptUtils.pause(thread, NEMESIS, disabled, this::captureWaitSite);
    }

    @Override
    public void preIo()
    {
        InterceptibleThread thread = ifIntercepted();
        if (thread == null || thread.isEvaluationDeterministic())
            return;

        thread.observe(ObservableAction.Kind.PRE_IO_CAPTURED);
        InterceptUtils.pause(thread, PRE_IO, disabled, this::captureWaitSite);
    }

    @Override
    public long randomSeed()
    {
        InterceptibleThread thread = ifIntercepted();
        if (thread == null || thread.isEvaluationDeterministic())
            return Thread.currentThread().getName().hashCode();

        return random.uniform(Long.MIN_VALUE, Long.MAX_VALUE);
    }

    @Override
    public synchronized UUID randomUUID()
    {
        long msb = random.uniform(0, 1L << 60);
        msb = ((msb << 4) & 0xffffffffffff0000L) | 0x4000 | (msb & 0xfff);
        return new UUID(msb, (1L << 63) | uniqueUuidCounter++);
    }

    @Override
    public void threadLocalRandomCheck(long seed)
    {
        if (onThreadLocalRandomCheck != null)
            onThreadLocalRandomCheck.accept(seed);
    }

    // TODO (alexp): wire this
    public static class ThreadLocalRandomCheck implements LongConsumer
    {
        final LongConsumer wrapped;
        private boolean disabled;

        public ThreadLocalRandomCheck(LongConsumer wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public void accept(long value)
        {
            if (wrapped != null)
                wrapped.accept(value);

            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                InterceptibleThread interceptibleThread = (InterceptibleThread) thread;
                if (interceptibleThread.isIntercepting())
                    return;
            }

            if (NonInterceptible.isPermitted(isDeterminismCheckStrict ? OPTIONAL : REQUIRED))
                return;

            if (!disabled)
                throw failWithOOM();
        }

        public void stop()
        {
            disabled = true;
        }
    }

    @Override
    public long nanoTime()
    {
        return SimulatedTime.Global.current().nanoTime();
    }

    @Override
    public long currentTimeMillis()
    {
        return SimulatedTime.Global.current().currentTimeMillis();
    }
}
