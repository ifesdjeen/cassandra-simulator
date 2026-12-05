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

package org.apache.cassandra.simulator.asm;

import java.util.EnumSet;

import org.junit.jupiter.api.Test;

import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.Flag.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.Flag.MONITORS;
import static org.apache.cassandra.simulator.asm.Flag.NEMESIS;
import static org.apache.cassandra.simulator.asm.Flag.SYSTEM_CLOCK;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ClassTransformationPolicyTest
{
    private final ClassTransformationPolicy.Default policy = new ClassTransformationPolicy.Default("a/", "b/");

    @Test
    void classesUnderAnyPrefixReceiveApplicationTransformations()
    {
        EnumSet<Flag> expected = EnumSet.of(MONITORS, GLOBAL_METHODS, LOCK_SUPPORT, NEMESIS, SYSTEM_CLOCK);
        assertEquals(expected, policy.configure("a/Example"));
        assertEquals(expected, policy.configure("b/nested/Example"));
    }

    @Test
    void classesOutsideEveryPrefixAreExcluded()
    {
        assertEquals(EnumSet.noneOf(Flag.class), policy.configure("c/Example"));
        assertEquals(EnumSet.noneOf(Flag.class), policy.configure("ab/Example"));
    }
}
