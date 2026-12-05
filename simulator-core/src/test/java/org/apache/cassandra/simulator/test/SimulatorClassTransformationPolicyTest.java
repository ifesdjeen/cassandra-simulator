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

import java.util.EnumSet;

import org.junit.jupiter.api.Test;

import org.apache.cassandra.simulator.asm.ClassTransformationPolicy;
import org.apache.cassandra.simulator.asm.Flag;

import static org.apache.cassandra.simulator.asm.Flag.DETERMINISTIC;
import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.Flag.HASHCODE;
import static org.apache.cassandra.simulator.asm.Flag.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.Flag.MONITORS;
import static org.apache.cassandra.simulator.asm.Flag.NEMESIS;
import static org.apache.cassandra.simulator.asm.Flag.SYSTEM_CLOCK;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class SimulatorClassTransformationPolicyTest
{
    private static final String PREFIX = "org/apache/cassandra/simulator/test/";

    private final ClassTransformationPolicy.Default policy = new ClassTransformationPolicy.Default(PREFIX);

    static class HashCodeBase
    {
    }

    static final class HashCodeChild extends HashCodeBase
    {
    }

    @Test
    void classesUnderPrefixReceiveApplicationTransformations()
    {
        assertFlags(PREFIX + "Example", MONITORS, GLOBAL_METHODS, LOCK_SUPPORT, NEMESIS, SYSTEM_CLOCK);
    }

    @Test
    void prefixUsesInternalNamesAndHonoursPackageBoundary()
    {
        assertFlags("org.apache.cassandra.simulator.test.Example");
        assertFlags("org/apache/cassandra/simulator/testSupport");
        assertFlags("org/apache/cassandra/simulator/testing/Example");
    }

    @Test
    void fastThreadLocalReceivesGlobalTransformationsOnly()
    {
        assertFlags("io/netty/util/concurrent/FastThreadLocal", GLOBAL_METHODS, LOCK_SUPPORT, NEMESIS);
        assertFlags("io/netty/util/concurrent/FastThreadLocalChild");
    }

    @Test
    void unrelatedClassesAreExcluded()
    {
        assertFlags("org/apache/cassandra/db/Mutation");
        assertFlags("accord/coordinate/Coordinator");
        assertFlags("example/Unrelated");
    }

    @Test
    void eligibleRootClassReceivesHashCodeInsertion()
    {
        assertFlags(internalName(HashCodeBase.class), MONITORS, GLOBAL_METHODS, LOCK_SUPPORT, HASHCODE, NEMESIS, SYSTEM_CLOCK);
    }

    @Test
    void subclassInheritsHashCodeInsertionFromInstrumentedParent()
    {
        assertFlags(internalName(HashCodeChild.class), MONITORS, GLOBAL_METHODS, LOCK_SUPPORT, NEMESIS, SYSTEM_CLOCK);
    }

    @Test
    void returnedFlagsAreMutable()
    {
        EnumSet<Flag> flags = policy.configure(PREFIX + "Example");
        flags.add(DETERMINISTIC);

        assertEquals(EnumSet.of(DETERMINISTIC, SYSTEM_CLOCK, MONITORS, GLOBAL_METHODS, LOCK_SUPPORT, NEMESIS), flags);
    }

    private static String internalName(Class<?> type)
    {
        return type.getName().replace('.', '/');
    }

    private void assertFlags(String internalClassName, Flag... expected)
    {
        EnumSet<Flag> flags = policy.configure(internalClassName);
        assertEquals(expected.length == 0 ? EnumSet.noneOf(Flag.class) : EnumSet.of(expected[0], expected), flags);
    }
}
