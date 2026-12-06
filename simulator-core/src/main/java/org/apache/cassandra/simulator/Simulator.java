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

package org.apache.cassandra.simulator;

import java.io.File;
import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;

import org.apache.cassandra.simulator.asm.ClassTransformationPolicy;
import org.apache.cassandra.simulator.asm.InterceptAsClassTransformer;
import org.apache.cassandra.simulator.asm.InterceptRule;
import org.apache.cassandra.simulator.context.ClassLoadingPolicy;
import org.apache.cassandra.simulator.context.IClassTransformer;
import org.apache.cassandra.simulator.context.IIsolatedExecutor;
import org.apache.cassandra.simulator.context.IsolatedClassLoader;
import org.apache.cassandra.simulator.context.IsolatedExecutor;
import org.apache.cassandra.simulator.step.ObservableAction;
import org.apache.cassandra.simulator.step.ObservableActions;
import org.apache.cassandra.simulator.step.Session;
import org.apache.cassandra.simulator.systems.InterceptedExecution;
import org.apache.cassandra.simulator.systems.InterceptedWait;
import org.apache.cassandra.simulator.systems.InterceptingExecutorFactory;
import org.apache.cassandra.simulator.systems.InterceptingGlobalMethods;
import org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods;
import org.apache.cassandra.simulator.systems.SimulatedAction;
import org.apache.cassandra.simulator.systems.SimulatedActionTask;
import org.apache.cassandra.simulator.systems.SimulatedExecution;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.systems.SimulatedTime;
import org.apache.cassandra.simulator.utils.KindOfSequence;
import org.apache.cassandra.simulator.utils.LongRange;
import org.apache.cassandra.simulator.utils.Closeable;
import org.apache.cassandra.simulator.utils.Intercept;
import org.apache.cassandra.simulator.utils.NoSimulation;

import static org.apache.cassandra.simulator.Action.Modifiers.NONE;
import static org.apache.cassandra.simulator.Action.Modifiers.START_THREAD;
import static org.apache.cassandra.simulator.InterceptHelper.methodDescriptor;

/**
 * Thin orchestrator that wires together all simulator subsystems for testing.
 *
 * The public API is intentionally narrow: create a simulator with a seed, start it,
 * run one or more {@link IIsolatedExecutor.SerializableRunnable} bodies through the
 * ASM-transformed classloader, and stop it. All thread creation, locking, and coordination
 * inside the bodies use standard Java concurrency primitives ({@code synchronized},
 * {@link java.util.concurrent.CountDownLatch}, {@link Thread#start()}, etc.) which the
 * ASM transformer rewrites to simulator-controlled equivalents.
 *
 * Typical usage:
 *
 *     try (Simulator sim = new Simulator(42L, "org/example/application/")) {
 *         sim.simulate((SerializableRunnable) () -> {
 *             // natural Java concurrency - all intercepted by ASM
 *             CountDownLatch latch = new CountDownLatch(1);
 *             new Thread(() -> { latch.countDown(); }).start();
 *             latch.await();
 *         });
 *     }
 *
 * The {@code monitorDelayChance} parameter controls how aggressively the simulator
 * injects scheduling points at {@code synchronized} block entry.  A value of {@code 0f}
 * means no delays (threads acquire uncontended locks without yielding); {@code 1.0f}
 * means every {@code synchronized} entry yields, maximising interleaving exploration.
 */
public class Simulator implements AutoCloseable
{
    private enum State { NEW, RUNNING, STOPPED }

    private final RandomSource random;
    private final SimulatedTime simulatedTime;
    private final Closeable simulatedTimeCloseable;
    private final Closeable secureRandomCloseable;
    private final InterceptingGlobalMethods globalMethods;
    private final SimulatedExecution simulatedExecution;
    private final InterceptingExecutorFactory executorFactory;
    private final Debug debug;
    private final ClassLoader classLoader;
    private final ThreadGroup threadGroup;
    private final ClassTransformationPolicy classTransformationPolicy;
    private final AtomicReference<Throwable> firstUncaught = new AtomicReference<>();
    private final float monitorDelayChance;
    private final Set<InterceptRule> customRules = new LinkedHashSet<>();
    private final List<DeferredReg> deferredRegistrations = new ArrayList<>();
    private volatile SessionImpl activeSession;
    private State state = State.NEW;

    /** Deferred factory registration: resolved against the simulation classloader at run-time. */
    private static final class DeferredReg
    {
        final String ownerInternal;
        final String methodName;
        final String implClassName;
        final boolean isZeroArg;

        DeferredReg(String ownerInternal, String methodName, String implClassName, boolean isZeroArg)
        {
            this.ownerInternal = ownerInternal;
            this.methodName = methodName;
            this.implClassName = implClassName;
            this.isZeroArg = isZeroArg;
        }
    }

    /**
     * Create a simulator with the given seed, class transformation prefix, and no monitor delay
     * (equivalent to {@code new Simulator(seed, 0f, classTransformationPrefix)}).
     */
    public Simulator(long seed, String classTransformationPrefix)
    {
        this(seed, 0f, true, classTransformationPrefix);
    }

    /**
     * Create a simulator with the given seed and monitor delay chance.
     *
     * @param seed                       deterministic seed for the random source
     * @param monitorDelayChance         probability (0.0-1.0) of injecting a scheduling-point delay
     *                                   before each {@code synchronized} block entry. Use {@code 1.0f}
     *                                   to maximise interleaving exploration; {@code 0f} to disable.
     * @param classTransformationPrefix  internal-name prefix of classes to transform
     */
    public Simulator(long seed, float monitorDelayChance, String classTransformationPrefix)
    {
        this(seed, monitorDelayChance, true, classTransformationPrefix);
    }

    /**
     * Create a simulator with the given seed, monitor delay chance, and optional park-site capture.
     *
     * @param seed                       deterministic seed for the random source
     * @param monitorDelayChance         probability (0.0-1.0) of injecting a scheduling-point delay
     *                                   before each {@code synchronized} block entry
     * @param captureParks               when {@code true}, the JVM stack trace is captured at every
     *                                   simulated park/wait call-site and included in thread name output
     *                                   for debugging and introspection
     * @param classTransformationPrefix  internal-name prefix of classes to transform
     */
    public Simulator(long seed, float monitorDelayChance, boolean captureParks, String classTransformationPrefix)
    {
        this(seed, monitorDelayChance, captureParks,
             new ClassTransformationPolicy.Default(Objects.requireNonNull(classTransformationPrefix, "classTransformationPrefix")));
    }

    /**
     * Create a simulator that transforms the classes selected by the given policy.
     *
     * @param seed                       deterministic seed for the random source
     * @param monitorDelayChance         probability (0.0-1.0) of injecting a scheduling-point delay
     *                                   before each {@code synchronized} block entry
     * @param captureParks               when {@code true}, the JVM stack trace is captured at every
     *                                   simulated park/wait call-site
     * @param classTransformationPolicy  selects the transformations applied to each loaded class
     */
    public Simulator(long seed, float monitorDelayChance, boolean captureParks, ClassTransformationPolicy classTransformationPolicy)
    {
        this.monitorDelayChance = monitorDelayChance;
        this.classTransformationPolicy = Objects.requireNonNull(classTransformationPolicy, "classTransformationPolicy");
        ClassLoader cl = getClass().getClassLoader();
        ClassLoader systemClassLoader = ClassLoader.getSystemClassLoader();
        if (cl != null && cl != systemClassLoader)
            throw new IllegalStateException("Simulator must be loaded by the system classloader; found " + cl);
        this.classLoader = cl != null ? cl : systemClassLoader;

        SimulatorInterceptRules.installAgentRules();

        RandomSource.Default rnd = new RandomSource.Default();
        rnd.reset(seed);
        this.random = rnd;

        // The JDK draws randomness (TLS, key generation) in untransformed code, so take it over at the provider level;
        // first, so a refused install leaves no other global state behind
        this.secureRandomCloseable = SimulatedSecureRandomProvider.install(random);

        // Zero-drift time configuration for deterministic tests
        LongRange zeroDrift = new LongRange(0L, 0L);
        // Disable discontinuities by returning a very large period
        KindOfSequence.Period discontinuityPeriod = r -> Long.MAX_VALUE / 2;

        this.simulatedTime = new SimulatedTime(
            1,                        // nodeCount = 1
            random,
            0L,                       // millisEpoch = 0 (start of simulated epoch)
            zeroDrift,                // no clock drift between nodes
            KindOfSequence.UNIFORM,   // uniform drift kind
            discontinuityPeriod,      // effectively no time discontinuities
            (kind, value) -> {}       // no-op time listener
        );

        // Register the per-node LocalTime with the global SimulatedTime
        this.simulatedTimeCloseable = simulatedTime.setup(1, classLoader);

        // Create the global method interceptor (monitor enter/exit, park/unpark, etc.)
        this.globalMethods = new InterceptingGlobalMethods(
            captureParks ? InterceptedWait.CaptureSites.Capture.WAKE : InterceptedWait.CaptureSites.Capture.NONE,
            null,        // no thread-local random checker
            t -> firstUncaught.compareAndSet(null, t), // store first uncaught exception
            random
        );

        // Wire the global static interceptor so instrumented code finds our methods
        AtomicInteger idCounter = new AtomicInteger(1);
        InterceptorOfGlobalMethods.Global.unsafeSet(globalMethods, idCounter::getAndIncrement);

        // Create the execution coordinator
        this.simulatedExecution = new SimulatedExecution();

        this.threadGroup = new ThreadGroup("sim-" + seed);
        this.executorFactory = simulatedExecution.factory(globalMethods, classLoader, threadGroup);
        this.globalMethods.setExecutorFactory(this.executorFactory);

        this.debug = new Debug();

        // TODO: there are quite a few JDK primitives that are still not instrumented
        // Default JDK primitive redirects; can be overridden or supplemented by intercept() calls.
        customRules.add(new InterceptRule.Constructor("java/util/IdentityHashMap",
                                                      "org/apache/cassandra/simulator/systems/InterceptedIdentityHashMap"));
        customRules.add(new InterceptRule.Constructor("java/util/concurrent/ConcurrentHashMap",
                                                      "org/apache/cassandra/simulator/systems/InterceptibleConcurrentHashMap"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newFixedThreadPool",
                                                        "(I)Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newSingleThreadExecutor",
                                                        "()Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newCachedThreadPool",
                                                        "()Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newScheduledThreadPool",
                                                        "(I)Ljava/util/concurrent/ScheduledExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newSingleThreadScheduledExecutor",
                                                        "()Ljava/util/concurrent/ScheduledExecutorService;"));

        // Preserve the standard ThreadFactory overloads. Their factory argument is intentionally
        // discarded because simulated executors create InterceptibleThread instances themselves.
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newFixedThreadPool",
                                                        "(ILjava/util/concurrent/ThreadFactory;)Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newSingleThreadExecutor",
                                                        "(Ljava/util/concurrent/ThreadFactory;)Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newCachedThreadPool",
                                                        "(Ljava/util/concurrent/ThreadFactory;)Ljava/util/concurrent/ExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newScheduledThreadPool",
                                                        "(ILjava/util/concurrent/ThreadFactory;)Ljava/util/concurrent/ScheduledExecutorService;"));
        customRules.add(InterceptRule.FactoryMethod.make("java/util/concurrent/Executors", "newSingleThreadScheduledExecutor",
                                                        "(Ljava/util/concurrent/ThreadFactory;)Ljava/util/concurrent/ScheduledExecutorService;"));
    }

    /**
     * Redirects selected instance methods on {@code fromClass} to public static methods on
     * {@code interceptorClass}. Each target method must be annotated with {@link Intercept}; its
     * first parameter receives the original invocation's receiver and its remaining signature
     * must match the source method exactly.
     */
    public Simulator interceptMethods(Class<?> fromClass, Class<?> interceptorClass)
    {
        if (state != State.NEW)
            throw new IllegalStateException("interceptMethods() must be called before ensureStarted()");

        String fromClassInternal = fromClass.getName().replace('.', '/');
        boolean found = false;
        for (Method interceptor : interceptorClass.getMethods())
        {
            if (!interceptor.isAnnotationPresent(Intercept.class))
                continue;
            found = true;

            if (!Modifier.isStatic(interceptor.getModifiers()))
                throw new IllegalArgumentException("Intercept method must be static: " + interceptor);

            Class<?>[] interceptorParameters = interceptor.getParameterTypes();
            if (interceptorParameters.length == 0 || !interceptorParameters[0].isAssignableFrom(fromClass))
                throw new IllegalArgumentException("First parameter must accept " + fromClass.getName() + ": " + interceptor);

            Class<?>[] sourceParameters = new Class<?>[interceptorParameters.length - 1];
            System.arraycopy(interceptorParameters, 1, sourceParameters, 0, sourceParameters.length);

            final Method source;
            try
            {
                source = fromClass.getMethod(interceptor.getName(), sourceParameters);
            }
            catch (NoSuchMethodException e)
            {
                throw new IllegalArgumentException("No source method matching intercept method " + interceptor, e);
            }

            if (Modifier.isStatic(source.getModifiers()))
                throw new IllegalArgumentException("Source method must be an instance method: " + source);
            if (source.getReturnType() != interceptor.getReturnType())
                throw new IllegalArgumentException("Intercept method must return " + source.getReturnType().getName() + ": " + interceptor);

            InterceptRule.MethodCall rule = new InterceptRule.MethodCall(fromClassInternal,
                                                                         source.getName(),
                                                                         methodDescriptor(source),
                                                                         interceptor.getDeclaringClass().getName().replace('.', '/'),
                                                                         methodDescriptor(interceptor));
            customRules.remove(rule);
            customRules.add(rule);
        }

        if (!found)
            throw new IllegalArgumentException(interceptorClass.getName() + " declares no public @Intercept methods");
        return this;
    }

    /**
     * Register a simulation-aware replacement for a class or interface.
     * Must be called before {@link #ensureStarted()} (or before the first {@link #simulate} call).
     *
     * Interface target (e.g. {@code WaitQueue.class}):
     * Scans the interface for {@link Intercept}-annotated static factory methods and generates
     * {@link InterceptRule.FactoryMethod} ASM redirect rules for each one. Also validates that
     * {@code implClass} overrides every {@link Intercept}-annotated instance method, or
     * that unoverridden methods are annotated {@link NoSimulation} on the interface.
     *
     * Concrete class target (e.g. {@code CountDownLatch.class}):
     * Generates a {@link InterceptRule.Constructor} rule so that every {@code new target(...)}
     * in instrumented code creates an {@code implClass} instance instead.  Also verifies that
     * {@code implClass} has constructors compatible with {@code target}'s public constructors.
     * Overrides any previously registered rule for the same target class.
     *
     * @param target   the class or interface to intercept
     * @param implClass the simulation-aware replacement; must extend or implement {@code target}
     * @return this simulator (fluent API)
     * @throws IllegalStateException if called after {@link #ensureStarted()}
     * @throws IllegalArgumentException if the registration is invalid
     */
    @SuppressWarnings("unchecked")
    public <T> Simulator intercept(Class<T> target, Class<? extends T> implClass)
    {
        if (state != State.NEW)
            throw new IllegalStateException("intercept() must be called before ensureStarted()");

        if (target.isInterface())
        {
            String ownerInternal = target.getName().replace('.', '/');

            for (Method m : target.getMethods())
            {
                if (!Modifier.isStatic(m.getModifiers())) continue;
                if (!m.isAnnotationPresent(Intercept.class)) continue;

                String descriptor = methodDescriptor(m);
                customRules.add(InterceptRule.FactoryMethod.make(ownerInternal, m.getName(), descriptor));

                // Defer factory registration until buildSchedule() so we can use the
                // simulation classloader (instanceCL) to create instances. This avoids
                // ClassCastException when CHECKCAST uses the simulation's version of the
                // interface but the factory was captured against the app classloader.
                Class<?>[] params = m.getParameterTypes();
                if (params.length == 0)
                {
                    try { implClass.getDeclaredConstructor(); }
                    catch (NoSuchMethodException e)
                    {
                        throw new IllegalArgumentException(implClass.getName() + " has no no-arg constructor for factory " + m.getName(), e);
                    }
                    deferredRegistrations.add(new DeferredReg(ownerInternal, m.getName(), implClass.getName(), true));
                }
                else if (params.length == 1 && params[0] == int.class)
                {
                    try { implClass.getDeclaredConstructor(int.class); }
                    catch (NoSuchMethodException e)
                    {
                        throw new IllegalArgumentException(implClass.getName() + " has no (int) constructor for factory " + m.getName(), e);
                    }
                    deferredRegistrations.add(new DeferredReg(ownerInternal, m.getName(), implClass.getName(), false));
                }
                else
                {
                    throw new IllegalArgumentException("Unsupported factory method signature for " + m + ": only () and (int) are currently supported");
                }
            }

            validateInterfaceCoverage(target, implClass);
        }
        else
        {
            // Constructor redirect: replace any existing rule for the same owner.
            String ownerInternal = target.getName().replace('.', '/');
            String implInternal  = implClass.getName().replace('.', '/');
            customRules.removeIf(r -> r instanceof InterceptRule.Constructor
                                      && ((InterceptRule.Constructor) r).fromClass.equals(ownerInternal));
            customRules.add(new InterceptRule.Constructor(ownerInternal, implInternal));

            validateConstructorCompatibility(target, implClass);
        }
        return this;
    }

    /** Checks that implClass overrides every @Intercept instance method, unless @NoSimulation. */
    private static <T> void validateInterfaceCoverage(Class<T> target, Class<? extends T> implClass)
    {
        List<String> uncovered = new ArrayList<>();
        for (Method m : target.getMethods())
        {
            if (Modifier.isStatic(m.getModifiers())) continue;
            if (!m.isAnnotationPresent(Intercept.class)) continue;
            if (m.isAnnotationPresent(NoSimulation.class)) continue;

            try
            {
                Method impl = implClass.getMethod(m.getName(), m.getParameterTypes());
                if (impl.getDeclaringClass() == target || impl.getDeclaringClass() == Object.class)
                    uncovered.add(m.toString());
            }
            catch (NoSuchMethodException e)
            {
                uncovered.add(m.toString());
            }
        }
        if (!uncovered.isEmpty())
            throw new IllegalArgumentException(implClass.getName() + " does not override @Intercept methods: " + uncovered);
    }

    /** Checks that implClass has a constructor compatible with each public constructor of target. */
    private static <T> void validateConstructorCompatibility(Class<T> target, Class<? extends T> implClass)
    {
        List<String> missing = new ArrayList<>();
        for (Constructor<?> c : target.getConstructors())
        {
            try
            {
                implClass.getConstructor(c.getParameterTypes());
            }
            catch (NoSuchMethodException e)
            {
                missing.add(c.toString());
            }
        }
        if (!missing.isEmpty())
            throw new IllegalArgumentException(implClass.getName() + " is missing constructors matching: " + missing);
    }

    /**
     * Register a custom factory for a specific static method, bypassing constructor-matching.
     * Use this when the implementation class constructor signature differs from the interface
     * factory signature (e.g. {@code InstrumentedSemaphore(int, boolean)} vs {@code newSemaphore(int)}).
     *
     * @param owner      the interface or class that declares the static factory method
     * @param methodName the name of the static factory method to intercept
     * @param factory    the factory to call instead (receives the single int argument)
     */
    public Simulator intercept(Class<?> owner, String methodName, IntFunction<Object> factory)
    {
        if (state != State.NEW)
            throw new IllegalStateException("interceptFactory() must be called before ensureStarted()");
        String ownerInternal = owner.getName().replace('.', '/');
        for (Method m : owner.getMethods())
        {
            if (!m.getName().equals(methodName)
                || !Modifier.isStatic(m.getModifiers())
                || m.getParameterCount() != 1
                || m.getParameterTypes()[0] != int.class)
                continue;
            customRules.add(InterceptRule.FactoryMethod.make(ownerInternal, methodName, methodDescriptor(m)));
            InterceptorOfGlobalMethods.Global.registerFactory(ownerInternal, methodName, factory);
            return this;
        }
        throw new IllegalArgumentException("No static method '" + methodName + "' on " + owner);
    }

    /**
     * Seal the configuration phase and mark the simulator as ready to run.
     * Idempotent: safe to call multiple times or to skip entirely — {@link #simulate}
     * and {@link #byStep} call this automatically.  Once called, {@link #intercept} and
     * {@link #interceptFactory} will throw.
     */
    public void ensureStarted()
    {
        if (state == State.STOPPED)
            throw new IllegalStateException("Cannot restart a stopped simulator");
        state = State.RUNNING;
    }

    /**
     * Run the simulation by transferring each body into an ASM-transformed
     * {@link IsolatedClassLoader}, wrapping each in a simulated thread, and executing
     * them under scheduler control.
     *
     * Inside the bodies, standard Java concurrency primitives are transparently
     * intercepted by the ASM transformer:
     * - {@code CountDownLatch.await/countDown} becomes scheduler-controlled through instrumented AQS.
     * - {@code thread.start()} becomes a scheduler-controlled thread start.
     * - {@code synchronized} blocks use simulator-controlled monitor acquire/release.
     * - {@code LockSupport.park/unpark} becomes scheduler-controlled park/unpark.
     *
     * Assertions thrown inside bodies propagate through {@link #close()}.
     *
     * @param bodies serializable runnables to execute as simulated threads
     * @return number of actions executed
     */
    public int simulate(IIsolatedExecutor.SerializableRunnable... bodies)
    {
        ensureStarted();
        ensureNoActiveSession("simulate");

        ActionSchedule schedule = buildSchedule(new ObservableActions(), bodies);
        int count = 0;
        while (schedule.hasNext())
        {
            schedule.next();
            count++;
        }
        return count;
    }

    /**
     * Convenience: create a simulator with the given seed and monitor-delay chance, run bodies,
     * and close — no boilerplate required.
     */
    public static int simulate(long seed, float monitorDelayChance, String classTransformationPrefix, IIsolatedExecutor.SerializableRunnable... bodies)
    {
        try (Simulator sim = new Simulator(seed, monitorDelayChance, classTransformationPrefix))
        {
            return sim.simulate(bodies);
        }
    }

    /**
     * A quick way to replace simulate call to run the test unsimulated
     */
    public static int runUnsimulated(long seed, float monitorDelayChance, IIsolatedExecutor.SerializableRunnable... bodies)
    {
        for (IIsolatedExecutor.SerializableRunnable body : bodies) {
            body.run();
        }
        return 0;
    }

    /** Convenience: same as {@link #simulate(long, float, String, IIsolatedExecutor.SerializableRunnable...)} with no monitor delay. */
    public static int simulate(long seed, String classTransformationPrefix, IIsolatedExecutor.SerializableRunnable body)
    {
        return simulate(seed, 0f, classTransformationPrefix, body);
    }

    // -- Step-by-step API ------------------------------------------------------

    /**
     * Prepare a simulation for step-by-step execution.
     *
     * The bodies are serialized into an {@link IsolatedClassLoader}, wrapped in
     * simulated thread actions, and queued in an {@link ActionSchedule} - but nothing
     * executes until the caller drives the returned {@link Session}.
     *
     * @param bodies serializable runnables to execute as simulated threads
     * @return a session that can be stepped and closed
     * @throws IllegalStateException if another step-by-step session is active
     */
    public Session byStep(IIsolatedExecutor.SerializableRunnable... bodies)
    {
        ensureStarted();
        ensureNoActiveSession("byStep");
        ObservableActions observableActions = new ObservableActions();
        SessionImpl session = new SessionImpl(buildSchedule(observableActions, bodies), observableActions);
        activeSession = session;
        return session;
    }

    private void ensureNoActiveSession(String operation)
    {
        if (activeSession != null)
            throw new IllegalStateException("Cannot call " + operation + " while a step-by-step session is active");
    }

    private final class SessionImpl implements Session
    {
        private final ActionSchedule schedule;
        private final ObservableActions observableActions;
        private ObservableActions.Sink observations;

        SessionImpl(ActionSchedule schedule, ObservableActions observableActions)
        {
            this.schedule = schedule;
            this.observableActions = observableActions;
        }

        @Override
        public boolean step()
        {
            if (!schedule.hasNext())
                return false;
            schedule.next();
            rethrowUncaught();
            return true;
        }

        @Override
        public Session enableDebug()
        {
            if (observations == null)
                observations = new ObservableActions.Sink();
            observableActions.enable(observations);
            return this;
        }

        @Override
        public Session disableDebug()
        {
            observableActions.disable();
            return this;
        }

        @Override
        public Optional<ObservableAction> stepUntil(Predicate<ObservableAction> predicate)
        {
            while (step())
            {
                for (ObservableAction action : drainObservedActions())
                {
                    if (predicate.test(action))
                        return Optional.of(action);
                }
            }
            return Optional.empty();
        }

        @Override
        public boolean stepThrough(int steps)
        {
            if (steps < 0)
                throw new IllegalArgumentException("steps must be non-negative");
            for (int i = 0; i < steps; i++)
            {
                if (!step())
                    return false;
            }
            return true;
        }

        @Override
        public Session runToEnd()
        {
            while (step())
            {
            }
            return this;
        }

        @Override
        public Optional<ObservableAction> lastAction()
        {
            return observations == null ? Optional.empty() : observations.lastAction();
        }

        @Override
        public List<ObservableAction> drainObservedActions()
        {
            return observations == null ? Collections.emptyList() : observations.drainObservedActions();
        }

        @Override
        public boolean hasNext()
        {
            return schedule.hasNext();
        }

        @Override
        public void close()
        {
            try
            {
                while (schedule.hasNext())
                    schedule.next();
                rethrowUncaught();
            }
            finally
            {
                disableDebug();
                Simulator.this.close();
            }
        }

        private void rethrowUncaught()
        {
            Throwable failure = firstUncaught.get();
            if (failure instanceof Error)             throw (Error) failure;
            if (failure instanceof RuntimeException)  throw (RuntimeException) failure;
            if (failure != null)                      throw new RuntimeException(failure);
        }
    }

    /**
     * Resolves deferred interface factory registrations using the simulation classloader.
     * Called from buildSchedule() after instanceCL is created so that factory-produced
     * objects are instances of the simulation classloader's version of the impl class,
     * matching the CHECKCAST target in the transformed bytecode.
     */
    private void registerDeferredFactories(IsolatedClassLoader instanceCL)
    {
        for (DeferredReg reg : deferredRegistrations)
        {
            try
            {
                Class<?> implCls = instanceCL.loadClass(reg.implClassName);
                if (reg.isZeroArg)
                {
                    Constructor<?> ctor = implCls.getDeclaredConstructor();
                    ctor.setAccessible(true);
                    Supplier<Object> factory = () -> {
                        try { return ctor.newInstance(); }
                        catch (Exception e) { throw new RuntimeException(e); }
                    };
                    InterceptorOfGlobalMethods.Global.registerFactory(reg.ownerInternal, reg.methodName, factory);
                }
                else
                {
                    Constructor<?> ctor = implCls.getDeclaredConstructor(int.class);
                    ctor.setAccessible(true);
                    IntFunction<Object> factory = n -> {
                        try { return ctor.newInstance(n); }
                        catch (Exception e) { throw new RuntimeException(e); }
                    };
                    InterceptorOfGlobalMethods.Global.registerFactory(reg.ownerInternal, reg.methodName, factory);
                }
            }
            catch (ClassNotFoundException | NoSuchMethodException e)
            {
                throw new RuntimeException("Failed to register deferred factory for " + reg.implClassName, e);
            }
        }
    }

    private ActionSchedule buildSchedule(ObservableActions observableActions, IIsolatedExecutor.SerializableRunnable... bodies)
    {
        URL[] urls = buildClasspath();

        IClassTransformer transformer = new InterceptAsClassTransformer(
            seed -> () -> monitorDelayChance,
            seed -> () -> 0f,
            (className, fieldName) -> null,
            ClassLoader.getSystemClassLoader(),
            name -> false,
            classTransformationPolicy,
            SimulatorInterceptRules.RULES,
            Collections.unmodifiableSet(new LinkedHashSet<>(customRules))
        );

        ClassLoader sharedClassLoader = ClassLoader.getSystemClassLoader();
        ClassLoadingPolicy policy = ClassLoadingPolicy.builder(sharedClassLoader)
                                                      .withDefaultSharedFilter(name ->
                                                          IsolatedClassLoader.getDefaultSharedFilter().test(name)
                                                          || (name.startsWith("org.apache.cassandra.simulator.")
                                                              && !name.startsWith("org.apache.cassandra.simulator.test."))
                                                          || name.startsWith("org.apache.cassandra.utils."))
                                                      .build();

        IsolatedClassLoader instanceCL = new IsolatedClassLoader(
            0, 1, urls,
            sharedClassLoader,
            policy,
            transformer
        );

        registerDeferredFactories(instanceCL);
        InterceptorOfGlobalMethods.Global.registerFactory("java/util/concurrent/Executors", "newFixedThreadPool",
                                                          (IntFunction<Object>) globalMethods::newFixedThreadPool);
        InterceptorOfGlobalMethods.Global.registerFactory("java/util/concurrent/Executors", "newSingleThreadExecutor",
                                                          (Supplier<Object>) globalMethods::newSingleThreadExecutor);
        InterceptorOfGlobalMethods.Global.registerFactory("java/util/concurrent/Executors", "newCachedThreadPool",
                                                          (Supplier<Object>) globalMethods::newCachedThreadPool);
        InterceptorOfGlobalMethods.Global.registerFactory("java/util/concurrent/Executors", "newScheduledThreadPool",
                                                          (IntFunction<Object>) globalMethods::newScheduledThreadPool);
        InterceptorOfGlobalMethods.Global.registerFactory("java/util/concurrent/Executors", "newSingleThreadScheduledExecutor",
                                                          (Supplier<Object>) globalMethods::newSingleThreadScheduledExecutor);

        IIsolatedExecutor.DynamicFunction<Serializable> transfer = IsolatedExecutor.transferTo(instanceCL);
        List<Action> actions = new ArrayList<>();
        for (int i = 0; i < bodies.length; i++)
        {
            Runnable transferred = transfer.apply(bodies[i]);
            actions.add(threadAction("-" + i, transferred, observableActions));
        }

        return new ActionSchedule(simulatedTime,
                                  () -> 0L,
                                  () -> 0L,
                                  new RunnableActionScheduler.Sequential(),
                                  new ActionSchedule.Work(ActionSchedule.Mode.FINITE,
                                                          Collections.singletonList(ActionList.of(actions))));
    }

    /**
     * Run the simulation from a list of plain {@link Thread} objects.  The runnable is
     * extracted from each thread via reflection, wrapped in a simulated thread action,
     * and scheduled sequentially.  The Thread objects themselves are never started.
     *
     * @param threads threads whose runnables to execute under simulation
     * @return number of actions executed
     */
    public int simulate(List<Thread> threads)
    {
        ensureStarted();
        ensureNoActiveSession("simulate");
        final Field targetField;
        try
        {
            targetField = Thread.class.getDeclaredField("target");
            targetField.setAccessible(true);
        }
        catch (NoSuchFieldException e)
        {
            throw new RuntimeException("Cannot access Thread.target - unexpected JDK version?", e);
        }

        ObservableActions observableActions = new ObservableActions();
        List<Action> actions = new ArrayList<>(threads.size());
        for (Thread thread : threads)
        {
            final Runnable body;
            try
            {
                body = (Runnable) targetField.get(thread);
            }
            catch (IllegalAccessException e)
            {
                throw new RuntimeException(e);
            }
            if (body == null)
                throw new IllegalArgumentException("Thread has no runnable target: " + thread.getName());
            actions.add(threadAction(thread.getName(), body, observableActions));
        }

        return executeSchedule(ActionList.of(actions), Integer.MAX_VALUE, new RunnableActionScheduler.Sequential());
    }

    /**
     * Shut down and release all resources.  Resets global interceptors so later tests are not
     * affected.  Rethrows any uncaught exception thrown by a simulated thread so test assertions
     * inside simulation bodies propagate correctly to the test framework.
     */
    @Override
    public void close()
    {
        state = State.STOPPED;
        executorFactory.close();
        globalMethods.close();
        simulatedTimeCloseable.close();
        secureRandomCloseable.close();
        InterceptorOfGlobalMethods.Global.unsafeReset();

        Throwable failure = firstUncaught.get();
        if (failure instanceof Error)         throw (Error) failure;
        if (failure instanceof RuntimeException) throw (RuntimeException) failure;
        if (failure != null) throw new RuntimeException(failure);
    }

    // -- Internal scheduling engine -----------------------------------------

    private int executeSchedule(ActionList initialActions, int maxActions)
    {
        return executeSchedule(initialActions, maxActions, new RunnableActionScheduler.RandomUniform(random));
    }

    private int executeSchedule(ActionList initialActions, int maxActions, RunnableActionScheduler scheduler)
    {
        if (state != State.RUNNING)
            throw new IllegalStateException("executeSchedule() called on simulator in state " + state);
        if (maxActions <= 0)
            throw new IllegalArgumentException("maxActions must be > 0, got: " + maxActions);

        ActionSchedule schedule = new ActionSchedule(
            simulatedTime,
            () -> 0L,   // FutureActionScheduler: zero scheduler delay
            () -> 0L,   // scheduler jitter: zero
            scheduler,
            new ActionSchedule.Work(ActionSchedule.Mode.FINITE,
                                    Collections.singletonList(initialActions))
        );

        int count = 0;
        while (schedule.hasNext() && count < maxActions)
        {
            schedule.next();
            count++;
        }
        return count;
    }

    private Action threadAction(String name, Runnable body, ObservableActions observableActions)
    {
        InterceptedExecution.InterceptedThreadStart start =
            new InterceptedExecution.InterceptedThreadStart(
                executorFactory.factory(name)::newThread,
                body,
                SimulatedAction.Kind.THREAD
            );
        return new SimulatedActionTask(
            "Thread[" + name + "]",
            SimulatedAction.Kind.THREAD,
            OrderOn.NONE,
            START_THREAD,
            NONE,
            simulatedTime,
            debug,
            start,
            observableActions
        );
    }

    private static URL[] buildClasspath()
    {
        String cp = System.getProperty("java.class.path");
        String[] parts = cp.split(File.pathSeparator);
        URL[] urls = new URL[parts.length];
        for (int i = 0; i < parts.length; i++)
        {
            try { urls[i] = new File(parts[i]).toURI().toURL(); }
            catch (MalformedURLException e) { throw new RuntimeException(e); }
        }
        return urls;
    }
}
