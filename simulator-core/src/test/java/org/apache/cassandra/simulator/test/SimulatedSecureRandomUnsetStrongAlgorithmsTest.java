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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.Security;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.systems.SimulatedSecureRandomProvider;
import org.apache.cassandra.simulator.utils.Closeable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Title: SimulatedSecureRandomProvider.install's Closeable throws NPE when securerandom.strongAlgorithms is unset.
 *
 * Issue: install() saves Security.getProperty("securerandom.strongAlgorithms"), which is null when the active
 * security config does not define that key. The close lambda then calls Security.setProperty(key, null)
 * (SimulatedSecureRandomProvider.java:63), which throws NullPointerException before Security.removeProvider runs,
 * leaving SimulatedProvider registered and the property set, so the next install throws "already installed".
 *
 * Expected: close() returns normally, the property is unset or empty (Security cannot remove a key),
 * the provider is removed, a second install succeeds, and getInstanceStrong() still finds no strong algorithm.
 * Actual: close() throws NullPointerException from Security.setProperty; provider and property stay; the second
 * install throws IllegalStateException("SimulatedProvider is already installed; is another Simulator still open?").
 *
 * Failure criterion (verbatim):
 * Run in a fresh JVM started with -Djava.security.properties==<file>, where <file> contains only `jdk.foo=1`.
 * (Shrunk: an empty <file> triggers the same failure.)
 * Precondition: assert Security.getProperty("securerandom.strongAlgorithms") == null. Then: Closeable c =
 * SimulatedSecureRandomProvider.install(new RandomSource.Default()); c.close(). Expected (correct behavior; each
 * check must hold, and the bug is reproduced if any fails): (1) c.close() completes without throwing. The buggy
 * outcome is java.lang.NullPointerException thrown from java.security.Security.setProperty, called from the close
 * lambda in SimulatedSecureRandomProvider.install (SimulatedSecureRandomProvider.java:63). (2) After close,
 * Security.getProperty("securerandom.strongAlgorithms") is null, or at least not equal to
 * "SimulatedPRNG:SimulatedProvider". The buggy value is "SimulatedPRNG:SimulatedProvider". (3) After close,
 * Security.getProvider("SimulatedProvider") == null. The buggy result is non-null, the provider still registered
 * at position 1. (4) A second SimulatedSecureRandomProvider.install(new RandomSource.Default()) returns a Closeable
 * without throwing. The buggy outcome is java.lang.IllegalStateException with a message containing
 * "SimulatedProvider is already installed; is another Simulator still open?". When run as a plain main or a forked
 * test, exit code 0 means correct and non-zero means the bug reproduced. The primary signature is the NPE from
 * Security.setProperty at SimulatedSecureRandomProvider.java:63.
 */
class SimulatedSecureRandomUnsetStrongAlgorithmsTest
{
    // HARNESS: security properties are process-global, so the trigger runs in a forked JVM whose
    // security config is replaced wholesale ('==') by an empty file, leaving securerandom.strongAlgorithms unset.
    @Test
    void closeRestoresUnsetStrongAlgorithmsAndAllowsReinstall(@TempDir Path dir) throws Exception
    {
        Path config = Files.createFile(dir.resolve("empty.security"));
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                             "-Djava.security.properties==" + config.toAbsolutePath(),
                                             "-cp", System.getProperty("java.class.path"),
                                             Child.class.getName())
                          .redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "forked JVM did not exit");
        System.out.println(output);

        // ORACLE: exit 0 means every check held; 1 means the bug reproduced; 2 means setup error
        assertEquals(0, process.exitValue(), "forked JVM reported the bug:\n" + output);
    }

    public static class Child
    {
        public static void main(String[] args)
        {
            String key = "securerandom.strongAlgorithms";
            if (Security.getProperty(key) != null)
            {
                System.out.println("SETUP ERROR: precondition failed, " + key + "=" + Security.getProperty(key));
                System.exit(2);
            }

            List<String> failures = new ArrayList<>();

            // TRIGGER: install then close with the strong-algorithms property unset
            Closeable c = SimulatedSecureRandomProvider.install(new RandomSource.Default());
            try { c.close(); }
            catch (Throwable t)
            {
                System.out.println("(1) close() threw:");
                t.printStackTrace(System.out);
                failures.add("(1) close() threw " + t);
            }

            String restored = Security.getProperty(key);
            if (restored != null && !restored.isEmpty())
                failures.add("(2) " + key + " left as " + restored);

            if (Security.getProvider(SimulatedSecureRandomProvider.NAME) != null)
                failures.add("(3) " + SimulatedSecureRandomProvider.NAME + " still registered");

            try { SimulatedSecureRandomProvider.install(new RandomSource.Default()).close(); }
            catch (Throwable t) { failures.add("(4) second install threw " + t); }

            // the restored property must behave like the unset one: no strong algorithm, as before install
            try { failures.add("(5) getInstanceStrong() returned " + SecureRandom.getInstanceStrong().getAlgorithm()); }
            catch (NoSuchAlgorithmException expected) { }
            catch (Throwable t) { failures.add("(5) getInstanceStrong() threw " + t); }

            failures.forEach(f -> System.out.println("FAIL " + f));
            System.exit(failures.isEmpty() ? 0 : 1);
        }
    }
}
