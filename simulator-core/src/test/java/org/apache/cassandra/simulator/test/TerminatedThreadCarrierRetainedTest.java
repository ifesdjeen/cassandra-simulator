package org.apache.cassandra.simulator.test;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.apache.cassandra.simulator.systems.InterceptibleThread;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Title: InterceptingGlobalMethods retains carriers of terminated intercepted threads (bindings leak).
 * Expected: once a thread started via startThread() terminates, its Binding no longer holds the carrier
 *           InterceptibleThread (or the entry is released); only `terminated` must remain readable.
 * Actual:   bind() adds an entry per thread to IdentityHashMap `bindings`; runBound() only sets terminated
 *           and clears joiners, so all N entries and carriers stay strongly reachable.
 * Failure criterion: by reflection, the count of Binding entries in `bindings` with carrier != null is 0,
 *           i.e. assertEquals(0, liveCarrierCount). Bug: expected 0 but got N (N=1 here).
 */
public class TerminatedThreadCarrierRetainedTest
{
    private static final int N = 1;

    @Test
    void terminatedThreadsReleaseCarriers()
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

                // ORACLE: every terminated thread's Binding must have released its carrier
                int liveCarrierCount = 0;
                synchronized (methods)
                {
                    for (Object b : bindings.values())
                    {
                        Field c = b.getClass().getDeclaredField("carrier");
                        c.setAccessible(true);
                        if (terminated.getBoolean(b) && c.get(b) != null) liveCarrierCount++;
                    }
                }
                assertEquals(0, liveCarrierCount, "terminated threads still holding carriers (bindings.size()=" + bindings.size() + ")");
            }
            catch (ReflectiveOperationException | InterruptedException e)
            {
                throw new AssertionError(e);
            }
        });
    }
}
