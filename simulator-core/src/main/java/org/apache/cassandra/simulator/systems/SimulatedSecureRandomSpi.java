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

import java.security.SecureRandomSpi;

import org.apache.cassandra.simulator.RandomSource;

/**
 * SecureRandom engine drawing every byte from the running Simulator's RandomSource, so randomness
 * drawn inside the untransformed JDK (TLS, key generation) depends only on the simulation seed.
 */
public class SimulatedSecureRandomSpi extends SecureRandomSpi
{
    // Read on every draw rather than captured at construction: the JDK caches default SecureRandom
    // instances for the life of the JVM, so one created in an earlier simulation must use the current one
    static volatile RandomSource random;

    @Override
    protected void engineSetSeed(byte[] seed)
    {
        // ignored: the simulation seed alone determines the bytes
    }

    @Override
    protected void engineNextBytes(byte[] bytes)
    {
        RandomSource random = SimulatedSecureRandomSpi.random;
        if (random == null)
            throw new IllegalStateException(SimulatedSecureRandomProvider.ALGORITHM + " used outside a running Simulator");

        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) random.uniform(0, 256);
    }

    @Override
    protected byte[] engineGenerateSeed(int numBytes)
    {
        byte[] seed = new byte[numBytes];
        engineNextBytes(seed);
        return seed;
    }
}
