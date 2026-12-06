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

import java.security.DrbgParameters;
import java.security.SecureRandomParameters;

import static java.security.DrbgParameters.Capability.PR_AND_RESEED;
import static java.security.DrbgParameters.Capability.RESEED_ONLY;

/**
 * DRBG accepting the DrbgParameters SUN's DRBG accepts, so a parameterised request resolves here rather than
 * to SUN. Parameters are validated and reported as SUN does, but never change the bytes: the simulation seed
 * alone decides them, and reseeding takes in no entropy.
 */
public class SimulatedDrbgSpi extends SimulatedSecureRandomSpi
{
    // SUN's highest supported strength
    private static final int MAX_STRENGTH = 256;
    private static final int DEFAULT_STRENGTH = 128;

    private final DrbgParameters.Instantiation params;

    // the constructor Provider.Service.newInstance looks up, with null for an unparameterised request
    public SimulatedDrbgSpi(SecureRandomParameters params)
    {
        if (params == null)
            params = DrbgParameters.instantiation(-1, RESEED_ONLY, null);
        if (!(params instanceof DrbgParameters.Instantiation))
            throw new IllegalArgumentException("Unsupported params: " + params.getClass());

        DrbgParameters.Instantiation requested = (DrbgParameters.Instantiation) params;
        if (requested.getStrength() > MAX_STRENGTH)
            throw new IllegalArgumentException("strength too big: " + requested.getStrength());

        // like SUN, whose mechanisms all support reseeding, report every instance as reseedable
        this.params = DrbgParameters.instantiation(requested.getStrength() < 0 ? DEFAULT_STRENGTH : requested.getStrength(),
                                                   requested.getCapability().supportsPredictionResistance() ? PR_AND_RESEED : RESEED_ONLY,
                                                   requested.getPersonalizationString());
    }

    @Override
    protected SecureRandomParameters engineGetParameters()
    {
        return params;
    }

    @Override
    protected void engineNextBytes(byte[] bytes, SecureRandomParameters params)
    {
        if (!(params instanceof DrbgParameters.NextBytes))
            throw new IllegalArgumentException("unknown params type:" + params.getClass());

        DrbgParameters.NextBytes next = (DrbgParameters.NextBytes) params;
        if (next.getStrength() > this.params.getStrength())
            throw new IllegalArgumentException("strength too high: " + next.getStrength());
        checkPredictionResistance(next.getPredictionResistance());
        engineNextBytes(bytes);
    }

    @Override
    protected void engineReseed(SecureRandomParameters params)
    {
        if (params == null)
            return;
        if (!(params instanceof DrbgParameters.Reseed))
            throw new IllegalArgumentException("unknown params type: " + params.getClass());

        checkPredictionResistance(((DrbgParameters.Reseed) params).getPredictionResistance());
    }

    private void checkPredictionResistance(boolean requested)
    {
        if (requested && !params.getCapability().supportsPredictionResistance())
            throw new IllegalArgumentException("pr not available");
    }
}
