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
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.net.Verb;

import static org.awaitility.Awaitility.await;

/**
 * A node doesn't get the notification that {@code cms initialize} sends at the end.
 */
public class ClusterMetadataUpgradeLostNotificationTest extends UpgradeTestBase
{
    @Test
    public void lostNotification() throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP).set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .singleUpgradeToCurrentFrom(v50)
        .setup(cluster -> {})
        .runAfterClusterUpgrade(cluster -> {
            cluster.filters().verbs(Verb.TCM_NOTIFY_REQ.id).to(3).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            cluster.filters().reset();

            // node 3 is up to date and can change the schema ...
            cluster.coordinator(3).execute("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY)", ConsistencyLevel.ONE);
            // ... but it still thinks that the cluster is migrating
            await().atMost(30, TimeUnit.SECONDS)
                   .until(() -> cluster.get(3).nodetoolResult("cms").getStdout().contains("Is Migrating: false"));
            cluster.get(3).nodetoolResult("move", "1234567").asserts().success();
        }).run();
    }
}
