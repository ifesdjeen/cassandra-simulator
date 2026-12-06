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

import java.security.GeneralSecurityException;
import java.security.ProviderException;
import java.security.SecureRandom;
import java.security.SecureRandomSpi;

/**
 * SHA1PRNG keeping SUN's contract that a seed set before the first draw replaces the state, so equally
 * seeded instances produce SUN's bytes; an instance drawn from unseeded is seeded from the simulation
 * (see SimulatedSecureRandomSpi) instead of the real entropy SUN would self-seed from.
 */
public class SimulatedSha1PrngSpi extends SecureRandomSpi
{
    // SHA-1 digest size, as SUN self-seeds
    private static final int SEED_BYTES = 20;

    // SUN's SHA1PRNG, deterministic once seeded
    private final SecureRandom delegate;
    // guarded by the SecureRandom's lock, as the service is not ThreadSafe
    private boolean seeded;

    public SimulatedSha1PrngSpi()
    {
        try
        {
            // name the provider: SHA1PRNG alone resolves to SimulatedProvider while it is installed
            delegate = SecureRandom.getInstance("SHA1PRNG", "SUN");
        }
        catch (GeneralSecurityException e)
        {
            throw new ProviderException(e);
        }
    }

    @Override
    protected void engineSetSeed(byte[] seed)
    {
        delegate.setSeed(seed);
        seeded = true;
    }

    @Override
    protected void engineNextBytes(byte[] bytes)
    {
        if (!seeded)
            engineSetSeed(SimulatedSecureRandomSpi.draw(SEED_BYTES));
        delegate.nextBytes(bytes);
    }

    @Override
    protected byte[] engineGenerateSeed(int numBytes)
    {
        // SUN's would read real entropy
        return SimulatedSecureRandomSpi.draw(numBytes);
    }
}
