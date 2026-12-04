/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.e2e.resourceIsolation;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.diagnostic.PendingDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.PendingJobDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupDiagnosticsCollector;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupMemberDiagnostic;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupSnapshot;
import org.apache.seatunnel.engine.server.operation.UpdateWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupChange;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupConflictException;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupNotFoundException;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Worker group placement on a cluster with a master and several named workers.
 *
 * <p>{@code worker_group} is a placement constraint, so a job that ignores it still runs and
 * finishes normally. The only way to see a violation is to read where the slots were granted, which
 * is what every test here asserts against the master's slot assignments.
 *
 * <p>The cluster follows the scenario of the worker group proposal: group A uses workers a and b,
 * group B uses workers b and c, worker b is shared and worker c is kept out of the built-in default
 * group. The groups are defined at runtime, one group or one worker per change, through the
 * operation behind the REST endpoint, because they are not part of the configuration files. Kept as
 * its own class instead of extending {@code TagFilterLateWorkerPlacementIT}: that test needs
 * members that differ in tags, while this one needs named workers and group definitions on the
 * master.
 */
@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class WorkerGroupPlacementIT {

    /** Job config whose worker group comes from the {@code worker_group} variable. */
    private static final String CONF_FILE =
            "resource-isolation/streaming_fake_to_console_worker_group.conf";

    /**
     * Fixed slots per worker. A job needs three slots, so a worker can host one job and has one
     * slot left, which is not enough for a second job.
     */
    private static final int WORKER_SLOTS = 4;

    /** One split enumerator task group plus one source/sink task group per parallelism unit. */
    private static final int JOB_SLOTS = 3;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60;
    private static final long JOB_TIMEOUT_SECONDS = 120;

    /** How long a queued job must stay PENDING to prove it is not merely slow to start. */
    private static final long PENDING_STABILITY_SECONDS = 6;

    /** The worker that is removed from the built-in default group. */
    private static final String DEDICATED_WORKER = "worker-c";

    private String testClusterName;
    private int hazelcastPort;
    private SeaTunnelConfig masterConfig;
    private HazelcastInstanceImpl master;
    private HazelcastInstanceImpl workerA;
    private HazelcastInstanceImpl workerB;
    private HazelcastInstanceImpl workerC;
    private SeaTunnelClient engineClient;

    @BeforeAll
    public void startCluster() {
        testClusterName = "WorkerGroupPlacementIT_" + System.currentTimeMillis();
        hazelcastPort = TestUtils.getAvailablePort(100);

        masterConfig = seaTunnelConfig(null);
        master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        workerA = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-a"));
        workerB = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-b"));
        workerC = SeaTunnelServerStarter.createWorkerHazelcastInstance(seaTunnelConfig("worker-c"));
        awaitRegisteredWorkers(3);

        // A new cluster has no group. They are defined from a node that is not the master, the way
        // a REST request that reaches such a node is forwarded: one change per group, and one for
        // the worker that leaves the built-in group.
        Assertions.assertEquals(0, readWorkerGroups(workerA).getVersion());
        baseGroups()
                .forEach(
                        (group, workers) ->
                                change(workerA, WorkerGroupChange.setGroup(group, workers)));
        Assertions.assertEquals(
                baseGroups().size() + 1,
                change(workerA, WorkerGroupChange.removeWorker("default", DEDICATED_WORKER))
                        .getVersion());

        Common.setDeployMode(DeployMode.CLIENT);
        Address masterAddress = master.getCluster().getLocalMember().getAddress();
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
        clientConfig
                .getNetworkConfig()
                .setAddresses(
                        Collections.singletonList(
                                masterAddress.getHost() + ":" + masterAddress.getPort()));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterAll
    public void stopCluster() {
        if (engineClient != null) {
            engineClient.close();
        }
        for (HazelcastInstanceImpl node : Arrays.asList(workerA, workerB, workerC, master)) {
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /** A job only gets slots from members of its group, and the default group skips worker c. */
    @Test
    public void testJobsAreOnlyPlacedOnMembersOfTheirGroup() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long jobInA = submit("A");
            jobIds.add(jobInA);
            awaitRunningOnlyOn(jobInA, workerA, workerB);

            // Worker b stays in the default group although it is in A and B; worker c is excluded.
            long jobInDefault = submit("default");
            jobIds.add(jobInDefault);
            awaitRunningOnlyOn(jobInDefault, workerA, workerB);

            // Workers a and b now have two free slots together, one less than a job needs. Worker c
            // has all its slots free, but it is excluded from the default group, so the next
            // default job has to wait instead of using it.
            long waitingJob = submit("default");
            jobIds.add(waitingJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(waitingJob));
                                Assertions.assertTrue(assignedSlotsForJob(waitingJob).isEmpty());
                                Assertions.assertTrue(
                                        assignedSlotsOn(workerC).isEmpty(),
                                        "Worker c must not host a job of the default group: "
                                                + assignedSlotsOn(workerC));
                            });
            cancelAndAwaitRelease(Collections.singletonList(waitingJob));
            jobIds.remove(Long.valueOf(waitingJob));

            // Group B can use worker c, which still has room for a whole job.
            long jobInB = submit("B");
            jobIds.add(jobInB);
            awaitRunningOnlyOn(jobInB, workerB, workerC);

            // A worker never grants more slots than it has, however many groups share it.
            for (HazelcastInstanceImpl worker : Arrays.asList(workerA, workerB, workerC)) {
                Assertions.assertTrue(
                        assignedSlotsOn(worker).size() <= WORKER_SLOTS,
                        "Worker " + address(worker) + " granted more slots than it has");
            }
        } finally {
            cancelAndAwaitRelease(jobIds);
        }
    }

    /**
     * Two groups that only share worker b cannot both use its last slots: the second job keeps
     * waiting without owning a slot, and starts once the first job gives its slots back.
     */
    @Test
    public void testSharedWorkerCapacityIsNotCountedTwice() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long firstJob = submit("shared-1");
            jobIds.add(firstJob);
            awaitRunningOnlyOn(firstJob, workerB);

            long secondJob = submit("shared-2");
            jobIds.add(secondJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(secondJob));
                                Assertions.assertTrue(
                                        assignedSlotsForJob(secondJob).isEmpty(),
                                        "A queued job must not keep a partial allocation: "
                                                + assignedSlotsForJob(secondJob));
                                Assertions.assertEquals(
                                        JOB_SLOTS, assignedSlotsForJob(firstJob).size());
                            });

            cancelAndAwaitRelease(Collections.singletonList(firstJob));
            jobIds.remove(Long.valueOf(firstJob));
            awaitRunningOnlyOn(secondJob, workerB);
        } finally {
            cancelAndAwaitRelease(jobIds);
        }
    }

    /**
     * A job whose group has no registered member waits, although other workers have free slots, and
     * is placed on the member once it registers. The member is identified by its name: a second
     * worker with the same name is not scheduled while the first one is registered, and takes over
     * the membership on its own address when the first one leaves.
     */
    @Test
    public void testJobWaitsForGroupMemberAndMembershipFollowsTheWorkerName() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        HazelcastInstanceImpl workerD = null;
        HazelcastInstanceImpl replacementD = null;
        try {
            long firstJob = submit("late");
            jobIds.add(firstJob);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.PENDING, jobStatus(firstJob));
                                Assertions.assertTrue(assignedSlotsForJob(firstJob).isEmpty());
                            });
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                PendingJobDiagnostic diagnostic = pendingDiagnostic(firstJob);
                                Assertions.assertNotNull(diagnostic);
                                Assertions.assertEquals("late", diagnostic.getWorkerGroup());
                                Assertions.assertEquals(
                                        "NO_REGISTERED_WORKER_IN_GROUP",
                                        diagnostic.getFailureReason());
                            });

            workerD =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig("worker-d"));
            awaitRegisteredWorkers(4);
            awaitRunningOnlyOn(firstJob, workerD);
            cancelAndAwaitRelease(Collections.singletonList(firstJob));
            jobIds.remove(Long.valueOf(firstJob));

            // A second worker registers under the same name on another address. The worker that
            // joined first keeps the name, so the new one is in no group yet.
            replacementD =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig("worker-d"));
            awaitRegisteredWorkers(5);
            Address firstAddress = address(workerD);
            Address replacementAddress = address(replacementD);
            Assertions.assertNotEquals(firstAddress, replacementAddress);
            Assertions.assertEquals(String.valueOf(firstAddress), lateMemberAddress());
            Assertions.assertEquals(Collections.emptyList(), workerGroupsOf(replacementAddress));
            Assertions.assertEquals(Arrays.asList("default", "late"), workerGroupsOf(firstAddress));

            // Once the first worker leaves, the name and the membership move to the new address.
            workerD.shutdown();
            workerD = null;
            awaitRegisteredWorkers(4);
            Assertions.assertEquals(String.valueOf(replacementAddress), lateMemberAddress());

            long secondJob = submit("late");
            jobIds.add(secondJob);
            awaitRunningOnlyOn(secondJob, replacementD);
        } finally {
            cancelAndAwaitRelease(jobIds);
            for (HazelcastInstanceImpl node : Arrays.asList(workerD, replacementD)) {
                if (node != null) {
                    node.shutdown();
                }
            }
            awaitRegisteredWorkers(3);
        }
    }

    /** Address of the registered worker that owns the only member name of group {@code late}. */
    private String lateMemberAddress() {
        return WorkerGroupDiagnosticsCollector.collectWorkerGroupSnapshot(
                        server().getCoordinatorService().getResourceManager())
                .getGroups().stream()
                .filter(group -> "late".equals(group.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("group late is not defined"))
                .getMembers()
                .get(0)
                .getAddress();
    }

    private List<String> workerGroupsOf(Address workerAddress) {
        return PendingDiagnosticsCollector.collectWorkerResourceSnapshot(
                        server().getCoordinatorService().getResourceManager())
                .getWorkers().stream()
                .filter(worker -> String.valueOf(workerAddress).equals(worker.getAddress()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("worker is not registered: " + workerAddress))
                .getWorkerGroups();
    }

    /** A node other than the master can read the groups, which crosses member serialization. */
    @Test
    public void testWorkerGroupsCanBeReadFromAnotherNode() {
        WorkerGroupSnapshot snapshot = readWorkerGroups(workerA);

        Assertions.assertTrue(snapshot.isAvailable());
        Assertions.assertTrue(snapshot.isEnabled());
        Assertions.assertTrue(snapshot.getVersion() >= 1, "version " + snapshot.getVersion());
        Assertions.assertEquals(
                Collections.singletonList(DEDICATED_WORKER), snapshot.getExcludedFromDefault());
        Map<String, WorkerGroupDiagnostic> groups =
                snapshot.getGroups().stream()
                        .collect(Collectors.toMap(WorkerGroupDiagnostic::getName, group -> group));
        Assertions.assertEquals(
                new HashSet<>(
                        Arrays.asList(
                                "default", "A", "B", "shared-1", "shared-2", "late", "online")),
                groups.keySet());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("worker-a", "worker-b")),
                memberNames(groups, "default"));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("worker-b", "worker-c")), memberNames(groups, "B"));
        Assertions.assertEquals(2, groups.get("B").getRegisteredMembers());
        Assertions.assertEquals(2 * WORKER_SLOTS, groups.get("B").getTotalSlots());
        // worker-d is defined as a member but is not running outside its own test.
        WorkerGroupMemberDiagnostic lateMember = groups.get("late").getMembers().get(0);
        Assertions.assertEquals("worker-d", lateMember.getName());
        Assertions.assertFalse(lateMember.isRegistered());
    }

    /**
     * Membership changes while the cluster runs: a new job follows the new members, a running job
     * stays where it is, and a group in use cannot be deleted.
     */
    @Test
    public void testMembershipChangeAppliesToNewJobsAndLeavesRunningJobsAlone() throws Exception {
        List<Long> jobIds = new ArrayList<>();
        try {
            long jobBeforeChange = submit("online");
            jobIds.add(jobBeforeChange);
            awaitRunningOnlyOn(jobBeforeChange, workerA);

            // Move the group from worker a to worker c, without restarting anything and without
            // naming any other group: add the new member, then remove the old one.
            long version = readWorkerGroups(workerB).getVersion();
            Assertions.assertEquals(
                    version + 1,
                    change(workerB, WorkerGroupChange.addWorker("online", "worker-c"))
                            .getVersion());
            WorkerGroupSnapshot moved =
                    change(
                            workerB,
                            WorkerGroupChange.removeWorker("online", "worker-a")
                                    .basedOn(version + 1));
            Assertions.assertEquals(version + 2, moved.getVersion());
            Assertions.assertEquals(
                    Collections.singleton("worker-c"),
                    memberNames(
                            moved.getGroups().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    WorkerGroupDiagnostic::getName,
                                                    group -> group)),
                            "online"));

            long jobAfterChange = submit("online");
            jobIds.add(jobAfterChange);
            awaitRunningOnlyOn(jobAfterChange, workerC);

            // The job that was already running keeps its slots on the worker that left the group.
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(PENDING_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, jobStatus(jobBeforeChange));
                                Assertions.assertEquals(JOB_SLOTS, assignedSlotsOn(workerA).size());
                            });

            // Both jobs still name the group, so it cannot be deleted. The rejection is raised on
            // the master and has to reach the node that sent the request.
            CompletionException rejected =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> change(workerB, WorkerGroupChange.deleteGroup("online")));
            WorkerGroupConflictException inUse =
                    findCause(rejected, WorkerGroupConflictException.class);
            Assertions.assertTrue(
                    inUse.getMessage()
                            .contains("Worker group 'online' is used by running or pending jobs"),
                    inUse.getMessage());

            // So does the answer for a worker that is no longer a member.
            CompletionException notAMember =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () ->
                                    change(
                                            workerB,
                                            WorkerGroupChange.removeWorker("online", "worker-a")));
            Assertions.assertTrue(
                    findCause(notAMember, WorkerGroupNotFoundException.class)
                            .getMessage()
                            .contains("Worker 'worker-a' is not a member of worker group 'online'"),
                    String.valueOf(notAMember.getCause()));
            Assertions.assertEquals(version + 2, readWorkerGroups(workerB).getVersion());
        } finally {
            cancelAndAwaitRelease(jobIds);
            change(workerA, WorkerGroupChange.setGroup("online", baseGroups().get("online")));
        }
    }

    /**
     * A master that takes over reads the definition its predecessor stored and continues with it.
     *
     * <p>The scenario stops the active master, so it runs on a small cluster of its own.
     */
    @Test
    public void testDefinitionIsKeptWhenAnotherMasterTakesOver() {
        String clusterName = "WorkerGroupFailoverIT_" + System.currentTimeMillis();
        int port = TestUtils.getAvailablePort(100);
        HazelcastInstanceImpl firstMaster = null;
        HazelcastInstanceImpl secondMaster = null;
        HazelcastInstanceImpl worker = null;
        try {
            firstMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            secondMaster =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            seaTunnelConfig(clusterName, port, null));
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            seaTunnelConfig(clusterName, port, "worker-x"));
            awaitRegisteredWorkers(firstMaster, 1);

            change(worker, WorkerGroupChange.setGroup("X", Collections.singletonList("worker-x")));
            change(worker, WorkerGroupChange.setGroup("Y", Collections.singletonList("worker-y")));
            List<String> excluded = Collections.singletonList("worker-x");
            Assertions.assertEquals(
                    3,
                    change(worker, WorkerGroupChange.removeWorker("default", "worker-x"))
                            .getVersion());

            // The active master fails without a chance to hand anything over.
            firstMaster.getLifecycleService().terminate();
            firstMaster = null;
            awaitRegisteredWorkers(secondMaster, 1);

            HazelcastInstanceImpl sender = worker;
            WorkerGroupSnapshot afterFailover = readWorkerGroups(sender);
            Assertions.assertEquals(3, afterFailover.getVersion());
            Assertions.assertEquals(excluded, afterFailover.getExcludedFromDefault());
            Map<String, WorkerGroupDiagnostic> groupsAfterFailover =
                    afterFailover.getGroups().stream()
                            .collect(
                                    Collectors.toMap(
                                            WorkerGroupDiagnostic::getName, group -> group));
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList("default", "X", "Y")),
                    groupsAfterFailover.keySet());
            Assertions.assertEquals(
                    Collections.singleton("worker-x"), memberNames(groupsAfterFailover, "X"));
            // The exclusion is enforced by the new master as well.
            Assertions.assertTrue(groupsAfterFailover.get("default").getMembers().isEmpty());
            SeaTunnelServer newMasterServer =
                    secondMaster.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Address workerAddress = address(worker);
            Assertions.assertTrue(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup("X", Collections.singleton(workerAddress)));
            Assertions.assertFalse(
                    newMasterServer
                            .getCoordinatorService()
                            .getResourceManager()
                            .isPlacementInWorkerGroup(null, Collections.singleton(workerAddress)));

            // The new master continues the version sequence instead of starting over.
            CompletionException outdated =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> change(sender, WorkerGroupChange.deleteGroup("Y").basedOn(0L)));
            Assertions.assertTrue(
                    findCause(outdated, WorkerGroupConflictException.class)
                            .getMessage()
                            .contains("is at version 3"),
                    String.valueOf(outdated.getCause()));
            Assertions.assertEquals(
                    4, change(sender, WorkerGroupChange.deleteGroup("Y").basedOn(3L)).getVersion());
        } finally {
            for (HazelcastInstanceImpl node : Arrays.asList(worker, secondMaster, firstMaster)) {
                if (node != null) {
                    node.shutdown();
                }
            }
        }
    }

    /** The groups every test of the shared cluster starts from. */
    private static Map<String, List<String>> baseGroups() {
        Map<String, List<String>> groups = new LinkedHashMap<>();
        groups.put("A", Arrays.asList("worker-a", "worker-b"));
        groups.put("B", Arrays.asList("worker-b", "worker-c"));
        groups.put("shared-1", Collections.singletonList("worker-b"));
        groups.put("shared-2", Collections.singletonList("worker-b"));
        groups.put("late", Collections.singletonList("worker-d"));
        groups.put("online", Collections.singletonList("worker-a"));
        return groups;
    }

    /** Reads the worker groups from the master through another node. */
    private static WorkerGroupSnapshot readWorkerGroups(HazelcastInstanceImpl from) {
        return (WorkerGroupSnapshot)
                NodeEngineUtil.sendOperationToMasterNode(
                                from.node.getNodeEngine(), new GetWorkerGroupsOperation())
                        .join();
    }

    /** Applies one change on the master through another node. */
    private static WorkerGroupSnapshot change(
            HazelcastInstanceImpl from, WorkerGroupChange change) {
        return (WorkerGroupSnapshot)
                NodeEngineUtil.sendOperationToMasterNode(
                                from.node.getNodeEngine(), new UpdateWorkerGroupsOperation(change))
                        .join();
    }

    private static <T extends Throwable> T findCause(Throwable failure, Class<T> expectedType) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (expectedType.isInstance(cause)) {
                return expectedType.cast(cause);
            }
        }
        throw new AssertionError("Expected a " + expectedType.getSimpleName(), failure);
    }

    private static Set<String> memberNames(
            Map<String, WorkerGroupDiagnostic> groups, String group) {
        return groups.get(group).getMembers().stream()
                .map(WorkerGroupMemberDiagnostic::getName)
                .collect(Collectors.toSet());
    }

    private long submit(String workerGroup) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("worker-group-" + workerGroup);
        ClientJobProxy job =
                engineClient
                        .createExecutionContext(
                                TestUtils.getResource(CONF_FILE),
                                Collections.singletonList("worker_group=" + workerGroup),
                                jobConfig,
                                masterConfig)
                        .execute();
        return job.getJobId();
    }

    /**
     * Waits until the job runs with all its slots, and checks that every slot is on an allowed
     * worker.
     */
    private void awaitRunningOnlyOn(long jobId, HazelcastInstanceImpl... allowedWorkers) {
        Set<Address> allowed =
                Arrays.stream(allowedWorkers)
                        .map(WorkerGroupPlacementIT::address)
                        .collect(Collectors.toSet());
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(JobStatus.RUNNING, jobStatus(jobId));
                            List<SlotProfile> slots = assignedSlotsForJob(jobId);
                            Assertions.assertEquals(
                                    JOB_SLOTS,
                                    slots.size(),
                                    "Unexpected slot count for job " + jobId + ": " + slots);
                            Assertions.assertTrue(
                                    slots.stream()
                                            .allMatch(slot -> allowed.contains(slot.getWorker())),
                                    "Job "
                                            + jobId
                                            + " may only use "
                                            + allowed
                                            + ", but got: "
                                            + slots);
                        });
    }

    private void cancelAndAwaitRelease(List<Long> jobIds) throws Exception {
        for (long jobId : jobIds) {
            try {
                server().getCoordinatorService().cancelJob(jobId).get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Cancel job {} failed; continuing with teardown", jobId, e);
            }
        }
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            for (long jobId : jobIds) {
                                Assertions.assertTrue(
                                        assignedSlotsForJob(jobId).isEmpty(),
                                        "Job " + jobId + " still owns slots after cancellation");
                            }
                        });
    }

    private PendingJobDiagnostic pendingDiagnostic(long jobId) {
        List<PendingJobDiagnostic> pendingJobs =
                server().getCoordinatorService()
                        .getPendingJobs(Collections.emptyMap(), jobId, 0)
                        .getPendingJobs();
        return pendingJobs.isEmpty() ? null : pendingJobs.get(0);
    }

    private JobStatus jobStatus(long jobId) {
        return server().getCoordinatorService().getJobStatus(jobId);
    }

    private List<SlotProfile> assignedSlotsForJob(long jobId) {
        return assignedSlots().stream()
                .filter(slot -> slot.getOwnerJobID() == jobId)
                .collect(Collectors.toList());
    }

    private List<SlotProfile> assignedSlotsOn(HazelcastInstanceImpl worker) {
        Address workerAddress = address(worker);
        return assignedSlots().stream()
                .filter(slot -> workerAddress.equals(slot.getWorker()))
                .collect(Collectors.toList());
    }

    private List<SlotProfile> assignedSlots() {
        return server().getCoordinatorService()
                .getResourceManager()
                .getAssignedSlots(Collections.emptyMap());
    }

    private void awaitRegisteredWorkers(int expectedCount) {
        awaitRegisteredWorkers(master, expectedCount);
    }

    /** Waits until the given node is the active master and knows the expected workers. */
    private static void awaitRegisteredWorkers(
            HazelcastInstanceImpl masterNode, int expectedCount) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer masterServer =
                                    masterNode
                                            .node
                                            .getNodeEngine()
                                            .getService(SeaTunnelServer.SERVICE_NAME);
                            Assertions.assertEquals(
                                    expectedCount,
                                    masterServer
                                            .getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()));
                        });
    }

    private SeaTunnelServer server() {
        return master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static Address address(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress();
    }

    private SeaTunnelConfig seaTunnelConfig(String workerName) {
        return seaTunnelConfig(testClusterName, hazelcastPort, workerName);
    }

    /**
     * Builds the config of one node. Only the feature switch is configured; the groups are defined
     * at runtime.
     *
     * @param clusterName cluster the node joins
     * @param port first Hazelcast port of that cluster
     * @param workerName name of the worker, or null for a master
     */
    private static SeaTunnelConfig seaTunnelConfig(
            String clusterName, int port, String workerName) {
        Config hazelcastConfig = Config.loadFromString(hazelcastConfig(port));
        hazelcastConfig.setClusterName(TestUtils.getClusterName(clusterName));

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        // Placement does not need the REST endpoint, and disabling it avoids contending for the
        // fixed HTTP port with other test classes.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A REJECT scheduler would fail a job that has to wait for a member or for capacity.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOTS);
        seaTunnelConfig.getEngineConfig().setWorkerName(workerName);

        WorkerGroupConfig workerGroupConfig = new WorkerGroupConfig();
        workerGroupConfig.setEnabled(true);
        seaTunnelConfig.getEngineConfig().setWorkerGroupConfig(workerGroupConfig);
        return seaTunnelConfig;
    }

    private static String hazelcastConfig(int hazelcastPort) {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    rest-api:\n"
                + "      enabled: true\n"
                + "      endpoint-groups:\n"
                + "        CLUSTER_WRITE:\n"
                + "          enabled: true\n"
                + "    join:\n"
                + "      tcp-ip:\n"
                + "        enabled: true\n"
                + "        member-list:\n"
                + "          - localhost\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: 100\n"
                + "      port: "
                + hazelcastPort
                + "\n"
                + "\n"
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.tcp.join.port.try.count: 30\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200\n";
    }
}
