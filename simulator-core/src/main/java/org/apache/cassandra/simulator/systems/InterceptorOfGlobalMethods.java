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
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntFunction;
import java.util.function.IntSupplier;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

import org.apache.cassandra.simulator.systems.InterceptedWait.CaptureSites;
import org.apache.cassandra.simulator.utils.Clock;
import org.apache.cassandra.simulator.utils.Closeable;
import org.apache.cassandra.simulator.utils.Shared;
import static org.apache.cassandra.simulator.utils.Shared.Recursive.INTERFACES;
import static org.apache.cassandra.simulator.utils.Shared.Scope.SIMULATION;

@SuppressWarnings("unused")
@Shared(scope = SIMULATION, ancestors = INTERFACES)
public interface InterceptorOfGlobalMethods extends InterceptorOfSystemMethods, Closeable
{
    /**
     * Start the given thread as a simulated thread.  If called from within a running
     * {@link InterceptibleThread}, the thread start is registered as a consequence action
     * of the currently-executing action so the scheduler controls when it runs.
     * If called from a non-intercepted thread, the thread is started directly.
     */
    void startThread(Thread thread);

    /**
     * The application thread whose run the current carrier is executing, else the current thread.
     */
    Thread currentThread();

    /**
     * The carrier bound to the given application thread by startThread, else the thread itself.
     */
    Thread carrierOf(Thread thread);

    /**
     * Thread#join(long) on an application thread, waiting in simulated time for its run to return.
     */
    void join(Thread thread, long millis) throws InterruptedException;

    boolean isAlive(Thread thread);
    Thread.State getState(Thread thread);

    ExecutorService newFixedThreadPool(int threads);
    ExecutorService newSingleThreadExecutor();
    ExecutorService newCachedThreadPool();
    ScheduledExecutorService newScheduledThreadPool(int threads);
    ScheduledExecutorService newSingleThreadScheduledExecutor();

    /**
     * If this interceptor is debugging wait/wake/now sites, return one initialised with the current trace of the
     * provided thread; otherwise return null.
     */
    CaptureSites captureWaitSite(Thread thread);

    /**
     * Returns the current thread as an InterceptibleThread IF it has its InterceptConsequences interceptor set.
     * Otherwise, one of the following will happen:
     *   * if the InterceptorOfWaits permits it, null will be returned;
     *   * if it does not, the process will be failed.
     */
    InterceptibleThread ifIntercepted();

    void uncaughtException(Thread thread, Throwable throwable);

    @PerClassLoader
    public static class IfInterceptibleThread extends None implements InterceptorOfGlobalMethods
    {
        static LongConsumer threadLocalRandomCheck;

        @Override
        public void startThread(Thread thread)
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                ((InterceptibleThread) current).interceptorOfGlobalMethods().startThread(thread);
            else
                thread.start();
        }

        @Override
        public Thread currentThread()
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                return ((InterceptibleThread) current).interceptorOfGlobalMethods().currentThread();
            return current;
        }

        @Override
        public Thread carrierOf(Thread thread)
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                return ((InterceptibleThread) current).interceptorOfGlobalMethods().carrierOf(thread);
            return thread;
        }

        @Override
        public void join(Thread thread, long millis) throws InterruptedException
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                ((InterceptibleThread) current).interceptorOfGlobalMethods().join(thread, millis);
            else
                thread.join(millis);
        }

        @Override
        public boolean isAlive(Thread thread)
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                return ((InterceptibleThread) current).interceptorOfGlobalMethods().isAlive(thread);
            return thread.isAlive();
        }

        @Override
        public Thread.State getState(Thread thread)
        {
            Thread current = Thread.currentThread();
            if (current instanceof InterceptibleThread)
                return ((InterceptibleThread) current).interceptorOfGlobalMethods().getState(thread);
            return thread.getState();
        }

        @Override
        public ExecutorService newFixedThreadPool(int threads)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().newFixedThreadPool(threads);
            return Executors.newFixedThreadPool(threads);
        }

        @Override
        public ExecutorService newSingleThreadExecutor()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().newSingleThreadExecutor();
            return Executors.newSingleThreadExecutor();
        }

        @Override
        public ExecutorService newCachedThreadPool()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().newCachedThreadPool();
            return Executors.newCachedThreadPool();
        }

        @Override
        public ScheduledExecutorService newScheduledThreadPool(int threads)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().newScheduledThreadPool(threads);
            return Executors.newScheduledThreadPool(threads);
        }

        @Override
        public ScheduledExecutorService newSingleThreadScheduledExecutor()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().newSingleThreadScheduledExecutor();
            return Executors.newSingleThreadScheduledExecutor();
        }

        @Override
        public CaptureSites captureWaitSite(Thread thread)
        {
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().captureWaitSite(thread);

            Thread currentThread = Thread.currentThread();
            if (currentThread instanceof InterceptibleThread)
                return ((InterceptibleThread) currentThread).interceptorOfGlobalMethods().captureWaitSite(thread);

            return null;
        }

        @Override
        public InterceptibleThread ifIntercepted()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().ifIntercepted();

            return null;
        }

        @Override
        public void waitUntil(long deadlineNanos) throws InterruptedException
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().waitUntil(deadlineNanos);
            }
            else
            {
                super.waitUntil(deadlineNanos);
            }
        }

        @Override
        public boolean waitUntil(Object monitor, long deadlineNanos) throws InterruptedException
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().waitUntil(monitor, deadlineNanos);

            return super.waitUntil(monitor, deadlineNanos);
        }

        @Override
        public void wait(Object monitor) throws InterruptedException
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().wait(monitor);
            }
            else
            {
                monitor.wait();
            }
        }

        @Override
        public void wait(Object monitor, long millis) throws InterruptedException
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().wait(monitor, millis);
            }
            else
            {
                monitor.wait(millis);
            }
        }

        @Override
        public void wait(Object monitor, long millis, int nanos) throws InterruptedException
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().wait(monitor, millis, nanos);
            }
            else
            {
                monitor.wait(millis, nanos);
            }
        }

        @Override
        public void preMonitorEnter(Object object, float chanceOfSwitch)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().preMonitorEnter(object, chanceOfSwitch);
            }
        }

        @Override
        public void preMonitorExit(Object object)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().preMonitorExit(object);
            }
        }

        @Override
        public void notify(Object monitor)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().notify(monitor);
            }
            else
            {
                monitor.notify();
            }
        }

        @Override
        public void notifyAll(Object monitor)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().notifyAll(monitor);
            }
            else
            {
                monitor.notifyAll();
            }
        }

        @Override
        public void park()
        {
            InterceptibleThread.park();
        }

        @Override
        public void parkNanos(long nanos)
        {
            InterceptibleThread.parkNanos(nanos);
        }

        @Override
        public void parkUntil(long millis)
        {
            InterceptibleThread.parkUntil(millis);
        }

        @Override
        public void park(Object blocker)
        {
            InterceptibleThread.park(blocker);
        }

        @Override
        public void parkNanos(Object blocker, long nanos)
        {
            InterceptibleThread.parkNanos(blocker, nanos);
        }

        @Override
        public void parkUntil(Object blocker, long millis)
        {
            InterceptibleThread.parkUntil(blocker, millis);
        }

        @Override
        public void unpark(Thread thread)
        {
            InterceptibleThread.unpark(thread);
        }

        @Override
        public void nemesis(float chance)
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().nemesis(chance);
            }
        }

        @Override
        public long randomSeed()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().randomSeed();
            }
            else
            {   // TODO: throw an exception? May result in non-determinism
                return super.randomSeed();
            }
        }

        @Override
        public UUID randomUUID()
        {
            Thread thread = Thread.currentThread();
            if (thread instanceof InterceptibleThread)
            {
                return ((InterceptibleThread) thread).interceptorOfGlobalMethods().randomUUID();
            }
            else
            {
                return super.randomUUID();
            }
        }

        @Override
        public void threadLocalRandomCheck(long seed)
        {
            if (threadLocalRandomCheck != null)
                threadLocalRandomCheck.accept(seed);
        }

        @Override
        public void uncaughtException(Thread thread, Throwable throwable)
        {
            if (thread instanceof InterceptibleThread)
                ((InterceptibleThread) thread).interceptorOfGlobalMethods().uncaughtException(thread, throwable);
        }

        @Override
        public long nanoTime()
        {
            return Clock.Global.nanoTime();
        }

        @Override
        public long currentTimeMillis()
        {
            return Clock.Global.currentTimeMillis();
        }

        public static void setThreadLocalRandomCheck(LongConsumer runnable)
        {
            threadLocalRandomCheck = runnable;
        }

        @Override
        public void close()
        {
        }
    }

    @SuppressWarnings("unused")
    public static class Global
    {
        private static class LoggerHandle
        {
            private static final Logger logger = System.getLogger(Global.class.getName());
        }

        private static Logger logger()
        {
            return LoggerHandle.logger;
        }

        private static InterceptorOfGlobalMethods methods;

        // Factory registries populated by Simulator.intercept().
        // Key format: internalOwnerClass + '.' + methodName
        private static final Map<String, Supplier<Object>> ZERO_ARG_FACTORIES = new ConcurrentHashMap<>();
        private static final Map<String, IntFunction<Object>> INT_ARG_FACTORIES = new ConcurrentHashMap<>();

        /** Register a zero-argument factory for a given owner class and method name. */
        public static void registerFactory(String ownerInternal, String methodName, Supplier<Object> factory)
        {
            ZERO_ARG_FACTORIES.put(ownerInternal + '.' + methodName, factory);
        }

        /** Register a single-int-argument factory for a given owner class and method name. */
        public static void registerFactory(String ownerInternal, String methodName, IntFunction<Object> factory)
        {
            INT_ARG_FACTORIES.put(ownerInternal + '.' + methodName, factory);
        }

        /**
         * Generic dispatch entry point used for future redirect strategies.
         * Delegates to the registered factory for the given owner + method key.
         */
        public static Object dispatch(String ownerInternal, String methodName, Object... args)
        {
            String key = ownerInternal + '.' + methodName;
            if (args.length == 0)
            {
                Supplier<Object> factory = ZERO_ARG_FACTORIES.get(key);
                if (factory != null) return factory.get();
            }
            else if (args.length == 1 && args[0] instanceof Integer)
            {
                IntFunction<Object> factory = INT_ARG_FACTORIES.get(key);
                if (factory != null) return factory.apply((Integer) args[0]);
            }
            throw new IllegalStateException("No factory registered for " + ownerInternal + '.' + methodName);
        }

        /**
         * ASM redirect target for zero-arg factory methods.
         * Routed from: any @Intercept zero-arg static factory (e.g. WaitQueue#newWaitQueue())
         *              [GlobalMethodTransformer, GLOBAL_METHODS]
         * The key is {@code "ownerInternal.methodName"} (precomputed at code-generation time).
         */
        public static Object dispatchZeroArg(String key)
        {
            Supplier<Object> factory = ZERO_ARG_FACTORIES.get(key);
            if (factory != null) return factory.get();
            throw new IllegalStateException("No factory registered for " + key);
        }

        /**
         * ASM redirect target for single-int factory methods.
         * Routed from: any @Intercept int-arg static factory (e.g. CassandraCountDownLatch#newCountDownLatch(int),
         *              Semaphore#newSemaphore(int))  [GlobalMethodTransformer, GLOBAL_METHODS]
         * The key is {@code "ownerInternal.methodName"} (precomputed at code-generation time).
         */
        public static Object dispatchIntArg(String key, int arg)
        {
            IntFunction<Object> factory = INT_ARG_FACTORIES.get(key);
            if (factory != null) return factory.apply(arg);
            throw new IllegalStateException("No factory registered for " + key);
        }

        // Thread#start()  [GlobalMethodTransformer, GLOBAL_METHODS, INVOKEVIRTUAL]
        public static void start(Thread thread)
        {
            methods.startThread(thread);
        }

        // Thread.currentThread()  [GlobalMethodTransformer, THREAD_START]
        public static Thread currentThread()
        {
            return methods.currentThread();
        }

        // Thread#join()  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static void join(Thread thread) throws InterruptedException
        {
            methods.join(thread, 0);
        }

        // Thread#join(long)  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static void join(Thread thread, long millis) throws InterruptedException
        {
            methods.join(thread, millis);
        }

        // Thread#join(long,int)  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static void join(Thread thread, long millis, int nanos) throws InterruptedException
        {
            if (millis < 0) throw new IllegalArgumentException("timeout value is negative");
            if (nanos < 0 || nanos > 999999) throw new IllegalArgumentException("nanosecond timeout value out of range");
            if (nanos > 0 && millis < Long.MAX_VALUE) millis++; // same rounding as the JDK
            methods.join(thread, millis);
        }

        // Thread#isAlive()  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static boolean isAlive(Thread thread)
        {
            return methods.isAlive(thread);
        }

        // Thread#getState()  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static Thread.State getState(Thread thread)
        {
            return methods.getState(thread);
        }

        // Thread#interrupt()  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static void interrupt(Thread thread)
        {
            methods.carrierOf(thread).interrupt();
        }

        // Thread#isInterrupted()  [GlobalMethodTransformer, THREAD_START, INVOKEVIRTUAL]
        public static boolean isInterrupted(Thread thread)
        {
            return methods.carrierOf(thread).isInterrupted();
        }

        public static CaptureSites captureWaitSite(Thread thread)
        {
            return methods.captureWaitSite(thread);
        }

        public static InterceptibleThread ifIntercepted()
        {
            return methods.ifIntercepted();
        }

        public static void uncaughtException(Thread thread, Throwable throwable)
        {
            // record before logging: logging may park the thread, letting the simulation finish before we report
            methods.uncaughtException(thread, throwable);
            logger().log(Logger.Level.ERROR, "Exception in thread " + thread, throwable);
        }

        // Future#get()  [GlobalMethodTransformer, GLOBAL_METHODS, INVOKEINTERFACE]
        public static <T> T get(Future<T> future) throws ExecutionException, InterruptedException
        {
            while (!future.isDone())
                InterceptorOfSystemMethods.Global.parkNanos(1000L);
            return future.get();
        }

        // Future#get(long, TimeUnit)  [GlobalMethodTransformer, GLOBAL_METHODS, INVOKEINTERFACE]
        public static <T> T get(Future<T> future, long timeout, TimeUnit unit)
                throws ExecutionException, InterruptedException, TimeoutException
        {
            long deadlineNanos = InterceptorOfSystemMethods.Global.nanoTime() + unit.toNanos(timeout);
            while (!future.isDone())
            {
                if (InterceptorOfSystemMethods.Global.nanoTime() >= deadlineNanos)
                    throw new TimeoutException();
                InterceptorOfSystemMethods.Global.parkNanos(1000L);
            }
            return future.get();
        }

        public static void unsafeReset()
        {
            ZERO_ARG_FACTORIES.clear();
            INT_ARG_FACTORIES.clear();
            Global.methods = new IfInterceptibleThread();
            InterceptorOfSystemMethods.Global.unsafeSet(methods);
        }

        public static void unsafeSet(InterceptorOfGlobalMethods methods, IntSupplier intSupplier)
        {
            unsafeSet(methods, new IdentityHashCode(intSupplier));
        }

        public static void unsafeSet(InterceptorOfGlobalMethods methods, ToIntFunction<Object> identityHashCode)
        {
            InterceptorOfSystemMethods.Global.unsafeSet(methods, identityHashCode);
            Global.methods = methods;
        }
    }

    static class IdentityHashCode implements ToIntFunction<Object>
    {
        static class LCGRandom implements IntSupplier
        {
            private static final int LCG_MULTIPLIER = 22695477;
            private final int constant;
            private int nextId;

            public LCGRandom(int constant)
            {
                this.constant = constant == 0 ? 1 : constant;
            }

            @Override
            public int getAsInt()
            {
                int id = nextId;
                nextId = (id * LCG_MULTIPLIER) + constant;
                id ^= id >> 16;
                return id;
            }
        }

        /**
         * Minimal WeakIdentityHashMap inlined here (previously a separate file).
         * Uses object identity (==) rather than equals/hashCode, and holds weak
         * references to keys so entries are eligible for GC when no other referents exist.
         * Not thread-safe; callers must synchronize externally.
         */
        private static class WeakIdentityHashMap<K, V>
        {
            private static final int DEFAULT_CAPACITY = 16;
            private static final float LOAD_FACTOR = 0.75f;

            private Entry<K, V>[] table;
            private int size;
            private final ReferenceQueue<K> queue = new ReferenceQueue<>();

            @SuppressWarnings("unchecked")
            WeakIdentityHashMap()
            {
                table = new Entry[DEFAULT_CAPACITY];
            }

            private static class Entry<K, V> extends WeakReference<K>
            {
                final int hash;
                V value;
                Entry<K, V> next;

                Entry(K key, V value, ReferenceQueue<K> queue, int hash, Entry<K, V> next)
                {
                    super(key, queue);
                    this.hash = hash;
                    this.value = value;
                    this.next = next;
                }
            }

            private int index(int hash)
            {
                return hash & (table.length - 1);
            }

            private static int identityHash(Object key)
            {
                int h = System.identityHashCode(key);
                h ^= (h >>> 20) ^ (h >>> 12);
                return h ^ (h >>> 7) ^ (h >>> 4);
            }

            @SuppressWarnings("unchecked")
            private void expungeStaleEntries()
            {
                Entry<K, V> e;
                while ((e = (Entry<K, V>) queue.poll()) != null)
                {
                    int i = index(e.hash);
                    Entry<K, V> prev = null;
                    Entry<K, V> cur = table[i];
                    while (cur != null)
                    {
                        Entry<K, V> next = cur.next;
                        if (cur == e)
                        {
                            if (prev == null) table[i] = next;
                            else prev.next = next;
                            cur.value = null;
                            size--;
                            break;
                        }
                        prev = cur;
                        cur = next;
                    }
                }
            }

            V get(Object key)
            {
                expungeStaleEntries();
                int hash = identityHash(key);
                Entry<K, V> e = table[index(hash)];
                while (e != null)
                {
                    if (e.hash == hash && e.get() == key)
                        return e.value;
                    e = e.next;
                }
                return null;
            }

            void put(K key, V value)
            {
                expungeStaleEntries();
                int hash = identityHash(key);
                int i = index(hash);
                for (Entry<K, V> e = table[i]; e != null; e = e.next)
                {
                    if (e.hash == hash && e.get() == key)
                    {
                        e.value = value;
                        return;
                    }
                }
                table[i] = new Entry<>(key, value, queue, hash, table[i]);
                size++;
                if (size >= table.length * LOAD_FACTOR)
                    resize();
            }

            @SuppressWarnings("unchecked")
            private void resize()
            {
                expungeStaleEntries();
                Entry<K, V>[] old = table;
                table = new Entry[old.length * 2];
                for (Entry<K, V> head : old)
                {
                    Entry<K, V> e = head;
                    while (e != null)
                    {
                        Entry<K, V> next = e.next;
                        K key = e.get();
                        if (key != null)
                        {
                            int i = index(e.hash);
                            e.next = table[i];
                            table[i] = e;
                        }
                        else
                        {
                            size--;
                        }
                        e = next;
                    }
                }
            }
        }

        private final IntSupplier nextId;
        private final WeakIdentityHashMap<Object, Integer> saved = new WeakIdentityHashMap<>();

        public IdentityHashCode(IntSupplier nextId)
        {
            this.nextId = nextId;
        }

        /**
         * As {@link #saved} is not thread safe, we want to preserve weak reference semantics. If we want to gracefully
         * support virtual threads at some point, we need to use a locking mechanism other than synchronized, since that
         * may introduce the risk of deadlock when virtual threads block on held monitors and won't release.
         */
        public synchronized int applyAsInt(Object value)
        {
            Integer id = saved.get(value);
            if (id == null)
            {
                id = nextId.getAsInt();
                saved.put(value, id);
            }
            return id;
        }
    }
}
