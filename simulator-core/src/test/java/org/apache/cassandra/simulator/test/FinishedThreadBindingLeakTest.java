package org.apache.cassandra.simulator.test;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptibleThread;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bug: InterceptingGlobalMethods leaks a Binding for every finished application thread.
 * Expected: once a started thread has finished and nothing joins it, its Binding entry is dropped,
 *           so bindings.size() stays bounded (ideally 0) independently of N.
 * Actual:   bind() puts every thread into the strong IdentityHashMap `bindings`; runBound()'s finally
 *           only marks terminated, so bindings.size() == N and every Thread/Runnable/carrier stays reachable.
 * Failure criterion: assertTrue(bindingsSize < N) fails with bindingsSize == 100.
 */
public class FinishedThreadBindingLeakTest
{
    private static final int N = 100;

    @Test
    void finishedThreadsAreUnbound()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            try
            {
                // TRIGGER: start N short-lived threads from an intercepting InterceptibleThread; never join them
                Object methods = ((InterceptibleThread) Thread.currentThread()).interceptorOfGlobalMethods();
                CountDownLatch done = new CountDownLatch(N);
                for (int i = 0; i < N; i++)
                    new Thread(done::countDown).start();
                done.await();

                // HARNESS: wait (simulated time) until every bound thread's runBound() finally has run
                Field f = methods.getClass().getDeclaredField("bindings");
                f.setAccessible(true);
                Map<?, ?> bindings = (Map<?, ?>) f.get(methods);
                Field terminated = null;
                for (int spins = 0; spins < 10_000; spins++)
                {
                    boolean all = true;
                    synchronized (methods)
                    {
                        for (Object b : bindings.values())
                        {
                            if (terminated == null) { terminated = b.getClass().getDeclaredField("terminated"); terminated.setAccessible(true); }
                            all &= terminated.getBoolean(b);
                        }
                    }
                    if (all) break;
                    Thread.sleep(1);
                }

                // ORACLE: no entries should remain for finished, un-joined threads
                int bindingsSize;
                synchronized (methods) { bindingsSize = bindings.size(); }
                assertEquals(0, bindingsSize, "bindings leaked: bindingsSize == " + bindingsSize + " after " + N + " threads finished");

                // a finished thread still reports TERMINATED once unbound, and join returns at once
                Thread finished = new Thread(() -> {});
                finished.start();
                finished.join();
                assertEquals(Thread.State.TERMINATED, finished.getState());
                assertFalse(finished.isAlive());
                finished.join();
                synchronized (methods) { assertTrue(bindings.isEmpty()); }
            }
            catch (ReflectiveOperationException | InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
    }

    @Test
    void parkedJoinerWakesAndBindingIsReleased()
    {
        Simulator.simulate(42L, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            try
            {
                Object methods = ((InterceptibleThread) Thread.currentThread()).interceptorOfGlobalMethods();
                CountDownLatch release = new CountDownLatch(1);
                Thread worker = new Thread(() -> {
                    try { release.await(); }
                    catch (InterruptedException e) { throw new AssertionError(e); }
                });
                worker.start();
                CountDownLatch joined = new CountDownLatch(1);
                Thread joiner = new Thread(() -> {
                    try { worker.join(); joined.countDown(); }
                    catch (InterruptedException e) { throw new AssertionError(e); }
                });
                joiner.start();
                Thread.sleep(10);
                assertTrue(worker.isAlive());
                release.countDown();
                joined.await();
                joiner.join();
                assertEquals(Thread.State.TERMINATED, worker.getState());

                Field f = methods.getClass().getDeclaredField("bindings");
                f.setAccessible(true);
                Map<?, ?> bindings = (Map<?, ?>) f.get(methods);
                synchronized (methods) { assertTrue(bindings.isEmpty()); }
            }
            catch (ReflectiveOperationException | InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
    }
}
