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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;

import static org.awaitility.Awaitility.await;

/**
 * A node that was down during {@code cms initialize} gets the cluster metadata as a snapshot, because there are at
 * least two snapshots when it starts. It must be possible to restart that node.
 */
public class ClusterMetadataUpgradeRestartAfterSnapshotTest extends UpgradeTestBase
{
    @Test
    public void restartWithSnapshotOnly() throws Throwable
    {
        test(cluster -> {
            cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
            cluster.get(3).startup();
            awaitInitialized(cluster);
        });
    }

    @Test
    public void restartWithSnapshotAndNewerChange() throws Throwable
    {
        test(cluster -> {
            // More than metadata_snapshot_frequency (100) changes, so there's a second snapshot without 'cms snapshot'
            for (int i = 0; i < 110; i++)
                alterTable(cluster, i);
            cluster.get(3).startup();
            awaitInitialized(cluster);

            alterTable(cluster, 110);
            await().atMost(30, TimeUnit.SECONDS)
                   .until(() -> cluster.get(3).executeInternal("SELECT epoch FROM system.local_metadata_log").length > 0);
        });
    }

    private static void alterTable(UpgradeableCluster cluster, int i)
    {
        cluster.coordinator(1).execute("ALTER TABLE " + KEYSPACE + ".tbl WITH comment = 'comment " + i + "'", ConsistencyLevel.ONE);
    }

    private static void awaitInitialized(UpgradeableCluster cluster)
    {
        await().atMost(30, TimeUnit.SECONDS)
               .until(() -> cluster.get(3).nodetoolResult("cms").getStdout().contains("Service State: REMOTE"));
    }

    private void test(RunOnCluster startNode3) throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP).set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .singleUpgradeToCurrentFrom(v50)
        .setup(cluster -> cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY)"))
        .runAfterClusterUpgrade(cluster -> {
            String node3 = cluster.get(3).config().broadcastAddress().getAddress().getHostAddress();
            cluster.get(3).shutdown().get();
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", node3).asserts().success();

            startNode3.run(cluster);

            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
        }).run();
    }
}
