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

import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import sun.misc.Unsafe;

import org.apache.cassandra.simulator.asm.BuiltInMethodRules;
import org.apache.cassandra.simulator.asm.InterceptAgent;
import org.apache.cassandra.simulator.asm.InterceptRule;
import org.apache.cassandra.simulator.systems.InterceptorOfGlobalMethods;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods;
import org.apache.cassandra.simulator.systems.SimulatedTime;
import org.apache.cassandra.simulator.utils.TimeUtils;

import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.GLOBAL_CLOCK;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.IDENTITY_HASH_CODE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.PROBE;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.SYSTEM_CLOCK;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.THREAD_START;
import static org.apache.cassandra.simulator.asm.BuiltInMethodRules.Group.TIME_UNIT_FALLBACK;

/**
 * Core-owned interception rules for classes transformed by a Simulator instance.
 */
final class SimulatorInterceptRules
{
    private static final String SYSTEM_METHODS = internalName(InterceptorOfSystemMethods.Global.class);
    private static final String GLOBAL_METHODS_CLASS = internalName(InterceptorOfGlobalMethods.Global.class);
    private static final String SIMULATED_TIME = internalName(SimulatedTime.Global.class);

    static final BuiltInMethodRules RULES = BuiltInMethodRules.builder()
        .add(GLOBAL_METHODS,
             new InterceptRule.MethodCall(internalName(TimeUnit.class), "sleep", "(J)V", SYSTEM_METHODS, "(Ljava/lang/Object;J)V"),
             new InterceptRule.StaticMethodCall("org/apache/cassandra/utils/Clock", "waitUntil", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("org/apache/cassandra/utils/concurrent/Awaitable$SyncAwaitable", "waitUntil", "(Ljava/lang/Object;J)Z", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(UUID.class), "randomUUID", "()Ljava/util/UUID;", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("com/google/common/util/concurrent/Uninterruptibles", "sleepUninterruptibly", "(JLjava/util/concurrent/TimeUnit;)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(Unsafe.class), "getUnsafe", "()Lsun/misc/Unsafe;", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(Thread.class), "sleep", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(Thread.class), "sleep", "(JI)V", SYSTEM_METHODS),
             new InterceptRule.MethodCall(internalName(Future.class), "get", "()Ljava/lang/Object;", GLOBAL_METHODS_CLASS, "(Ljava/util/concurrent/Future;)Ljava/lang/Object;"),
             new InterceptRule.MethodCall(internalName(Future.class), "get", "(JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;", GLOBAL_METHODS_CLASS, "(Ljava/util/concurrent/Future;JLjava/util/concurrent/TimeUnit;)Ljava/lang/Object;"))
        .add(IDENTITY_HASH_CODE,
             new InterceptRule.StaticMethodCall(internalName(System.class), "identityHashCode", "(Ljava/lang/Object;)I", SYSTEM_METHODS))
        .add(TIME_UNIT_FALLBACK,
             new InterceptRule.MethodCall(internalName(TimeUnit.class), "sleep", "(J)V", SYSTEM_METHODS, "(Ljava/lang/Object;J)V"))
        .add(PROBE,
             new InterceptRule.StaticMethodCall(internalName(ThreadLocalRandom.class), "advanceProbe", "(I)I", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall("java/util/concurrent/atomic/Striped64", "advanceProbe", "(I)I", SYSTEM_METHODS))
        .add(THREAD_START,
             new InterceptRule.MethodCall(internalName(Thread.class), "start", "()V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)V"),
             new InterceptRule.StaticMethodCall(internalName(Thread.class), "currentThread", "()Ljava/lang/Thread;", GLOBAL_METHODS_CLASS),
             new InterceptRule.MethodCall(internalName(Thread.class), "join", "()V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)V"),
             new InterceptRule.MethodCall(internalName(Thread.class), "join", "(J)V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;J)V"),
             new InterceptRule.MethodCall(internalName(Thread.class), "join", "(JI)V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;JI)V"),
             new InterceptRule.MethodCall(internalName(Thread.class), "isAlive", "()Z", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)Z"),
             new InterceptRule.MethodCall(internalName(Thread.class), "getState", "()Ljava/lang/Thread$State;", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)Ljava/lang/Thread$State;"),
             new InterceptRule.MethodCall(internalName(Thread.class), "interrupt", "()V", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)V"),
             new InterceptRule.MethodCall(internalName(Thread.class), "isInterrupted", "()Z", GLOBAL_METHODS_CLASS, "(Ljava/lang/Thread;)Z"))
        .add(LOCK_SUPPORT,
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "park", "()V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "park", "(Ljava/lang/Object;)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "parkNanos", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "parkNanos", "(Ljava/lang/Object;J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "parkUntil", "(J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "parkUntil", "(Ljava/lang/Object;J)V", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(LockSupport.class), "unpark", "(Ljava/lang/Thread;)V", SYSTEM_METHODS))
        .add(GLOBAL_CLOCK,
             new InterceptRule.StaticMethodCall(internalName(TimeUtils.class), "timestampMicros", "()J", SIMULATED_TIME))
        .add(SYSTEM_CLOCK,
             new InterceptRule.StaticMethodCall(internalName(System.class), "nanoTime", "()J", SYSTEM_METHODS),
             new InterceptRule.StaticMethodCall(internalName(System.class), "currentTimeMillis", "()J", SYSTEM_METHODS))
        .build();

    private SimulatorInterceptRules()
    {
    }

    static void installAgentRules()
    {
        InterceptAgent.install(RULES);
    }

    private static String internalName(Class<?> type)
    {
        return type.getName().replace('.', '/');
    }
}
