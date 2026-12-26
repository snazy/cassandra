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

package org.apache.cassandra.distributed.upgrade;

import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * {@code cms initialize} fails after INITIALIZE_CMS has been committed.
 * The command must either succeed or leave the cluster in gossip mode, so that it can be repeated.
 */
public class ClusterMetadataUpgradeFailureAfterInitializeTest extends UpgradeTestBase
{
    @Test
    public void restartAfterFailure() throws Throwable
    {
        test(cluster -> {
            boolean success = initialize(cluster) == 0;
            cluster.get(1).shutdown().get();
            cluster.get(1).startup();
            for (int i = 1; i <= 3; i++)
                assertEquals("node" + i, success ? (i == 1 ? "LOCAL" : "REMOTE") : "GOSSIP", serviceState(cluster, i));
        });
    }

    @Test
    public void retryAfterFailure() throws Throwable
    {
        test(cluster -> {
            if (initialize(cluster) != 0)
                cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
        });
    }

    private static int initialize(UpgradeableCluster cluster)
    {
        BBState.fail.set(true);
        int rc = cluster.get(1).nodetoolResult("cms", "initialize").getRc();
        assertFalse("failure was not injected", BBState.fail.get());
        return rc;
    }

    private static String serviceState(UpgradeableCluster cluster, int node)
    {
        String out = cluster.get(node).nodetoolResult("cms").getStdout();
        return out.replaceAll("(?s).*Service State: (\\w+).*", "$1");
    }

    private void test(RunOnCluster test) throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP).set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .withBuilder(b -> b.withInstanceInitializer(BBInstaller::install))
        .singleUpgradeToCurrentFrom(v50)
        .setup(cluster -> {})
        .runAfterClusterUpgrade(test)
        .run();
    }

    @Shared
    public static class BBState
    {
        public static final AtomicBoolean fail = new AtomicBoolean();
    }

    public static class BBInstaller
    {
        public static void install(ClassLoader cl, Integer node)
        {
            try
            {
                new ByteBuddy().rebase(DistributedMetadataLogKeyspace.class)
                               .method(named("getLogState").and(takesArguments(2)))
                               .intercept(MethodDelegation.to(BBInterceptor.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
            catch (NoClassDefFoundError e)
            {
                // the class doesn't exist in versions before 6.0
            }
        }
    }

    public static class BBInterceptor
    {
        @SuppressWarnings("unused")
        public static LogState getLogState(@SuperCall Callable<LogState> zuper) throws Exception
        {
            // Only fail the call in Election.finish(), which happens after INITIALIZE_CMS has been committed
            for (StackTraceElement e : Thread.currentThread().getStackTrace())
                if (e.getClassName().endsWith(".Election") && BBState.fail.getAndSet(false))
                    throw new IllegalStateException("Injected failure after INITIALIZE_CMS");
            return zuper.call();
        }
    }
}
