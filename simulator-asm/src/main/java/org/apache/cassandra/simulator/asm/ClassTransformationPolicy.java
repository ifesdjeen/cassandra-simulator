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

import java.io.Serializable;
import java.lang.reflect.Method;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;

import static org.apache.cassandra.simulator.asm.Flag.GLOBAL_METHODS;
import static org.apache.cassandra.simulator.asm.Flag.HASHCODE;
import static org.apache.cassandra.simulator.asm.Flag.LOCK_SUPPORT;
import static org.apache.cassandra.simulator.asm.Flag.MONITORS;
import static org.apache.cassandra.simulator.asm.Flag.NEMESIS;
import static org.apache.cassandra.simulator.asm.Flag.SYSTEM_CLOCK;
import static org.apache.cassandra.simulator.asm.InterceptClasses.dotsToSlashes;

/**
 * Configures the transformations applied to a class before its bytecode is visited.
 */
@FunctionalInterface
public interface ClassTransformationPolicy
{
    EnumSet<Flag> configure(String internalClassName);

    static ClassTransformationPolicy none()
    {
        return (internalClassName) -> EnumSet.noneOf(Flag.class);
    }

    /**
     * Selects transformations for application classes loaded by a Simulator instance.
     */
    final class Default implements ClassTransformationPolicy
    {
        // Warn just once per class instance
        private final Set<String> warned = new HashSet<>();

        private final String[] prefixes;

        /**
         * @param prefixes internal-name prefixes of the application classes to transform
         */
        public Default(String... prefixes)
        {
            this.prefixes = prefixes.clone();
        }

        @Override
        public EnumSet<Flag> configure(String internalClassName)
        {
            EnumSet<Flag> flags = EnumSet.noneOf(Flag.class);
            boolean matchesPrefix = matchesPrefix(internalClassName);
            if (matchesPrefix)
            {
                flags.add(MONITORS);
                flags.add(SYSTEM_CLOCK);
            }

            if (matchesPrefix && shouldInsertHashCode(internalClassName))
                flags.add(HASHCODE);

            if (matchesGlobalMethods(internalClassName))
            {
                flags.add(GLOBAL_METHODS);
                flags.add(LOCK_SUPPORT);
                flags.add(NEMESIS);
            }
            return flags;
        }

        private boolean matchesPrefix(String name)
        {
            for (String prefix : prefixes)
            {
                if (name.startsWith(prefix))
                    return true;
            }
            return false;
        }

        private boolean matchesGlobalMethods(String name)
        {
            if (matchesPrefix(name))
                return true;

            // TODO: add a rule to instrument FTL explicitly
            return name.equals("io/netty/util/concurrent/FastThreadLocal");
        }

        /**
         * Insert deterministic hashCode only when doing so does not change an inherited implementation
         * or break serialization between classloaders.
         */
        private boolean shouldInsertHashCode(String internalClassName)
        {
            String externalClassName = internalClassName.replace('/', '.');
            try
            {
                ClassLoader classLoader = getClass().getClassLoader();
                if (classLoader == null)
                    classLoader = ClassLoader.getSystemClassLoader();

                Class<?> sharedClass = classLoader.loadClass(externalClassName);
                if (sharedClass.isInterface() || sharedClass.isEnum() || sharedClass.isArray() || sharedClass.isSynthetic())
                    return false;

                String parent = dotsToSlashes(sharedClass.getSuperclass().getName());
                if (matchesPrefix(parent))
                    return false;

                try
                {
                    Method method = sharedClass.getMethod("hashCode");
                    if (method.getDeclaringClass() != Object.class)
                        return false;
                }
                catch (NoSuchMethodException ignore)
                {
                }

                if (!Serializable.class.isAssignableFrom(sharedClass))
                    return true;

                try
                {
                    sharedClass.getDeclaredField("serialVersionUID");
                    return true;
                }
                catch (NoSuchFieldException e)
                {
                    if (!Throwable.class.isAssignableFrom(sharedClass) && warned.add(externalClassName))
                        System.err.println("No serialVersionUID on Serializable " + sharedClass);
                    return false;
                }
            }
            catch (ClassNotFoundException e)
            {
                return false;
            }
        }
    }
}
