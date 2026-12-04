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

package org.apache.seatunnel.engine.server.resourcemanager.group;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class WorkerGroupManagerTest {

    private static final Supplier<Map<String, ? extends Collection<Long>>> NO_JOBS =
            Collections::emptyMap;

    /** Version of the scenario definition: two groups created and one worker removed. */
    private static final long SCENARIO_VERSION = 3;

    /** Keeps the definition in memory, like the cluster state does for the masters. */
    private static class InMemoryStore implements WorkerGroupStateStore {
        private volatile String definition;
        private final AtomicInteger writes = new AtomicInteger();
        private volatile boolean failWrites;

        @Override
        public String read() {
            return definition;
        }

        @Override
        public void write(String newDefinition) {
            if (failWrites) {
                throw new IllegalStateException("store is not reachable");
            }
            writes.incrementAndGet();
            definition = newDefinition;
        }
    }

    private static WorkerGroupManager enabledManager(InMemoryStore store) {
        WorkerGroupManager manager = new WorkerGroupManager(true, () -> store);
        manager.load();
        return manager;
    }

    private static Map<String, List<String>> scenarioGroups() {
        Map<String, List<String>> groups = new LinkedHashMap<>();
        groups.put("A", Arrays.asList("worker-a", "worker-b"));
        groups.put("B", Arrays.asList("worker-b", "worker-c"));
        return groups;
    }

    /** Groups from the STIP-47 scenario: a and c are dedicated, b is shared, c leaves default. */
    private static WorkerGroupManager scenarioManager() {
        return scenarioManager(new InMemoryStore());
    }

    /** Builds the scenario with one change per group and worker, which ends at version 3. */
    private static WorkerGroupManager scenarioManager(InMemoryStore store) {
        WorkerGroupManager manager = enabledManager(store);
        scenarioGroups()
                .forEach(
                        (group, workers) ->
                                manager.update(
                                        WorkerGroupChange.setGroup(group, workers), NO_JOBS));
        manager.update(WorkerGroupChange.removeWorker("default", "worker-c"), NO_JOBS);
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        return manager;
    }

    private static WorkerProfile worker(int port, String workerName) throws UnknownHostException {
        WorkerProfile workerProfile = new WorkerProfile(new Address("127.0.0.1", port));
        Map<String, String> attributes = new HashMap<>();
        attributes.put("team", "team1");
        if (workerName != null) {
            attributes.put(Constant.WORKER_NAME_ATTRIBUTE, workerName);
        }
        workerProfile.setAttributes(attributes);
        return workerProfile;
    }

    private static List<Address> joinOrder(WorkerProfile... workers) {
        return Arrays.stream(workers).map(WorkerProfile::getAddress).collect(Collectors.toList());
    }

    private static List<String> names(List<WorkerProfile> workers) {
        return workers.stream().map(WorkerGroupManager::workerName).collect(Collectors.toList());
    }

    @Test
    public void testGroupContainsOnlyItsListedWorkers() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, b, c);

        Assertions.assertEquals(
                Arrays.asList("worker-a", "worker-b"),
                names(manager.filterMembers("A", workers, () -> joinOrder(a, b, c))));
        // worker-b is shared: it is a candidate for both groups.
        Assertions.assertEquals(
                Arrays.asList("worker-b", "worker-c"),
                names(manager.filterMembers("B", workers, () -> joinOrder(a, b, c))));
        Assertions.assertTrue(
                manager.filterMembers("undefined", workers, () -> joinOrder(a, b, c)).isEmpty());
    }

    @Test
    public void testDefaultGroupKeepsGroupedWorkersUnlessExcluded() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        WorkerProfile ungrouped = worker(5804, "worker-d");
        List<WorkerProfile> workers = Arrays.asList(a, b, c, ungrouped);

        // Joining a group does not remove a worker from default; only the exclude list does.
        List<String> expected = Arrays.asList("worker-a", "worker-b", "worker-d");
        Assertions.assertEquals(
                expected,
                names(
                        manager.filterMembers(
                                WorkerGroupManager.DEFAULT_GROUP,
                                workers,
                                () -> joinOrder(a, b, c, ungrouped))));
        // A request without a group uses the default group.
        Assertions.assertEquals(
                expected,
                names(manager.filterMembers(null, workers, () -> joinOrder(a, b, c, ungrouped))));

        Assertions.assertEquals(Arrays.asList("default", "A"), manager.groupsOf("worker-a"));
        Assertions.assertEquals(Arrays.asList("default", "A", "B"), manager.groupsOf("worker-b"));
        Assertions.assertEquals(Collections.singletonList("B"), manager.groupsOf("worker-c"));
    }

    @Test
    public void testWorkerWithoutNameIsIdentifiedByAddress() throws Exception {
        WorkerGroupManager manager = enabledManager(new InMemoryStore());
        manager.update(
                WorkerGroupChange.setGroup("A", Collections.singletonList("127.0.0.1:5801")),
                NO_JOBS);
        WorkerProfile unnamed = worker(5801, null);
        WorkerProfile other = worker(5802, null);

        Assertions.assertEquals("127.0.0.1:5801", WorkerGroupManager.workerName(unnamed));
        Assertions.assertEquals(
                Collections.singletonList("127.0.0.1:5801"),
                names(
                        manager.filterMembers(
                                "A",
                                Arrays.asList(unnamed, other),
                                () -> joinOrder(unnamed, other))));
    }

    @Test
    public void testDuplicateNameIsOwnedByTheWorkerThatJoinedFirst() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile first = worker(5801, "worker-a");
        WorkerProfile second = worker(5802, "worker-a");

        // The registry order must not matter, only the cluster join order does.
        List<WorkerProfile> members =
                manager.filterMembers(
                        "A", Arrays.asList(second, first), () -> joinOrder(first, second));
        Assertions.assertEquals(1, members.size());
        Assertions.assertEquals(first.getAddress(), members.get(0).getAddress());

        // The later worker is not scheduled at all, not even through the default group.
        List<WorkerProfile> defaultMembers =
                manager.filterMembers(
                        null, Arrays.asList(second, first), () -> joinOrder(first, second));
        Assertions.assertEquals(1, defaultMembers.size());
        Assertions.assertEquals(first.getAddress(), defaultMembers.get(0).getAddress());

        // Once the first worker leaves, the remaining one owns the name.
        List<WorkerProfile> afterLeave =
                manager.filterMembers(
                        "A", Collections.singletonList(second), () -> joinOrder(second));
        Assertions.assertEquals(second.getAddress(), afterLeave.get(0).getAddress());
    }

    @Test
    public void testJoinOrderIsOnlyReadWhenANameIsDuplicated() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        List<WorkerProfile> workers = new ArrayList<>();
        workers.add(worker(5801, "worker-a"));
        workers.add(worker(5802, "worker-b"));

        Assertions.assertEquals(
                2,
                manager.filterMembers(
                                "A",
                                workers,
                                () -> {
                                    throw new AssertionError("join order must not be read");
                                })
                        .size());
    }

    @Test
    public void testResolveJobWorkerGroup() {
        Assertions.assertEquals("default", WorkerGroupManager.resolveJobWorkerGroup(null));
        Assertions.assertEquals(
                "default", WorkerGroupManager.resolveJobWorkerGroup(new HashMap<>()));
        Map<String, Object> envOptions = new HashMap<>();
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "  ");
        Assertions.assertEquals("default", WorkerGroupManager.resolveJobWorkerGroup(envOptions));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), " A ");
        Assertions.assertEquals("A", WorkerGroupManager.resolveJobWorkerGroup(envOptions));
    }

    @Test
    public void testCheckJobWorkerGroup() {
        WorkerGroupManager manager = scenarioManager();
        Map<String, Object> envOptions = new HashMap<>();

        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "default");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "A");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions));

        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "C");
        JobException unknownGroup =
                Assertions.assertThrows(
                        JobException.class, () -> manager.checkJobWorkerGroup(envOptions));
        Assertions.assertTrue(
                unknownGroup
                        .getMessage()
                        .contains("`worker_group = \"C\"`, but this worker group is not defined"),
                unknownGroup.getMessage());
        Assertions.assertTrue(
                unknownGroup.getMessage().contains("[A, B]"), unknownGroup.getMessage());
    }

    @Test
    public void testDisabledManagerOnlyAcceptsTheDefaultGroup() {
        WorkerGroupManager manager = WorkerGroupManager.DISABLED;
        Map<String, Object> envOptions = new HashMap<>();

        Assertions.assertFalse(manager.isEnabled());
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "default");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions));

        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "A");
        JobException disabled =
                Assertions.assertThrows(
                        JobException.class, () -> manager.checkJobWorkerGroup(envOptions));
        Assertions.assertTrue(
                disabled.getMessage().contains("worker groups are not enabled on this cluster"),
                disabled.getMessage());
        Assertions.assertTrue(
                disabled.getMessage().contains("worker-group.enabled: true"),
                disabled.getMessage());
    }

    @Test
    public void testNothingIsDefinedBeforeTheFirstChange() throws Exception {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = enabledManager(store);
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");

        Assertions.assertEquals(0, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().isEmpty());
        Assertions.assertTrue(manager.getExcludedFromDefault().isEmpty());
        // Without a definition every registered worker is in the default group, as before.
        Assertions.assertEquals(
                Arrays.asList("worker-a", "worker-b"),
                names(manager.filterMembers(null, Arrays.asList(a, b), () -> joinOrder(a, b))));
        // Reading an empty store must not create a document.
        Assertions.assertNull(store.read());
    }

    @Test
    public void testChangeIsStoredAndLoadedByAMasterThatTakesOver() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager firstMaster = scenarioManager(store);

        Assertions.assertEquals(SCENARIO_VERSION, firstMaster.getDefinition().getVersion());
        Assertions.assertEquals(SCENARIO_VERSION, store.writes.get());

        // A new active master creates a new manager and reads what the previous one stored.
        WorkerGroupManager nextMaster = enabledManager(store);
        Assertions.assertEquals(SCENARIO_VERSION, nextMaster.getDefinition().getVersion());
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(nextMaster.getGroups().keySet()));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                nextMaster.getGroups().get("B"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), nextMaster.getExcludedFromDefault());
        Assertions.assertTrue(nextMaster.isMember("A", "worker-b"));
        Assertions.assertFalse(nextMaster.isMember("default", "worker-c"));
    }

    @Test
    public void testOneWorkerIsAddedAndRemovedWithoutNamingTheOtherMembers() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        WorkerGroupDefinition added =
                manager.update(WorkerGroupChange.addWorker("A", " worker-d "), NO_JOBS);
        Assertions.assertEquals(SCENARIO_VERSION + 1, added.getVersion());
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-a", "worker-b", "worker-d")),
                manager.getGroups().get("A"));

        WorkerGroupDefinition removed =
                manager.update(WorkerGroupChange.removeWorker("A", "worker-a"), NO_JOBS);
        Assertions.assertEquals(SCENARIO_VERSION + 2, removed.getVersion());
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-d")),
                manager.getGroups().get("A"));

        // The group that was not named, and the workers removed from default, stay as they were.
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                manager.getGroups().get("B"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), manager.getExcludedFromDefault());
        Assertions.assertTrue(
                enabledManager(store).getDefinition().hasSameMembership(manager.getDefinition()));
    }

    @Test
    public void testSetGroupCreatesAGroupOrReplacesAllItsMembers() {
        WorkerGroupManager manager = scenarioManager();

        manager.update(WorkerGroupChange.setGroup("C", Collections.emptyList()), NO_JOBS);
        Assertions.assertEquals(
                Arrays.asList("A", "B", "C"), new ArrayList<>(manager.getGroups().keySet()));
        Assertions.assertTrue(manager.getGroups().get("C").isEmpty());

        manager.update(
                WorkerGroupChange.setGroup("A", Arrays.asList("worker-x", "worker-y")), NO_JOBS);
        // A replaced group keeps its place, and only its own members change.
        Assertions.assertEquals(
                Arrays.asList("A", "B", "C"), new ArrayList<>(manager.getGroups().keySet()));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-x", "worker-y")),
                manager.getGroups().get("A"));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                manager.getGroups().get("B"));
    }

    @Test
    public void testWorkerIsRemovedFromTheDefaultGroupAndPutBack() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, c);

        manager.update(WorkerGroupChange.removeWorker("default", "worker-a"), NO_JOBS);
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-c", "worker-a")),
                manager.getExcludedFromDefault());
        Assertions.assertTrue(
                manager.filterMembers(null, workers, () -> joinOrder(a, c)).isEmpty());
        // Leaving the default group does not touch the other groups of the worker.
        Assertions.assertEquals(Collections.singletonList("A"), manager.groupsOf("worker-a"));

        manager.update(WorkerGroupChange.addWorker("default", "worker-c"), NO_JOBS);
        Assertions.assertEquals(
                Collections.singleton("worker-a"), manager.getExcludedFromDefault());
        Assertions.assertEquals(
                Collections.singletonList("worker-c"),
                names(manager.filterMembers(null, workers, () -> joinOrder(a, c))));
    }

    @Test
    public void testBuiltInDefaultGroupCannotBeCreatedReplacedOrDeleted() {
        WorkerGroupManager manager = scenarioManager();

        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("default", Collections.singletonList("worker-a")),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.deleteGroup("default"),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");
    }

    @Test
    public void testChangeToSomethingThatDoesNotExistIsRejected() {
        WorkerGroupManager manager = scenarioManager();

        // A misspelled group must not be created on the side by adding a worker to it.
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.addWorker("AA", "worker-d"),
                "Worker group 'AA' is not defined. Defined worker groups: [A, B]");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("AA", "worker-a"),
                "Worker group 'AA' is not defined");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.deleteGroup("AA"),
                "Worker group 'AA' is not defined");
        // A misspelled worker must be reported instead of looking like a successful removal.
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("A", "worker-c"),
                "Worker 'worker-c' is not a member of worker group 'A'");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("default", "worker-c"),
                "Worker 'worker-c' has already been removed from the built-in worker group");
    }

    @Test
    public void testChangeBasedOnAnOutdatedVersionIsRejected() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        // Two administrators read the same version of group A. The first change is applied.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(
                                WorkerGroupChange.setGroup(
                                                "A", Collections.singletonList("worker-a"))
                                        .basedOn(SCENARIO_VERSION),
                                NO_JOBS)
                        .getVersion());

        // The second one is still based on that version and must not overwrite the first.
        WorkerGroupConflictException conflict =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.setGroup(
                                                        "A", Arrays.asList("worker-a", "worker-d"))
                                                .basedOn(SCENARIO_VERSION),
                                        NO_JOBS));
        Assertions.assertTrue(
                conflict.getMessage()
                        .contains(
                                "is at version "
                                        + (SCENARIO_VERSION + 1)
                                        + ", but the request is based on version "
                                        + SCENARIO_VERSION),
                conflict.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION + 1, manager.getDefinition().getVersion());
        Assertions.assertEquals(Collections.singleton("worker-a"), manager.getGroups().get("A"));
        Assertions.assertEquals(SCENARIO_VERSION + 1, store.writes.get());

        // Without a version the same change is applied to the definition as it is now.
        Assertions.assertEquals(
                SCENARIO_VERSION + 2,
                manager.update(WorkerGroupChange.addWorker("A", "worker-d"), NO_JOBS).getVersion());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> WorkerGroupChange.addWorker("A", "worker-e").basedOn(-1L));
    }

    @Test
    public void testChangeToWhatIsAlreadyThereKeepsTheVersion() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        // A caller that applies the same desired state again must not grow the stored history.
        List<WorkerGroupChange> repeated =
                Arrays.asList(
                        WorkerGroupChange.setGroup(
                                "A", Arrays.asList("worker-b", "worker-a", " worker-b ")),
                        WorkerGroupChange.addWorker("A", "worker-a"),
                        WorkerGroupChange.addWorker("default", "worker-a"));
        for (WorkerGroupChange change : repeated) {
            Assertions.assertEquals(
                    SCENARIO_VERSION,
                    manager.update(change, NO_JOBS).getVersion(),
                    change::toString);
        }
        Assertions.assertEquals(SCENARIO_VERSION, store.writes.get());
    }

    @Test
    public void testGroupUsedByJobsCannotBeDeleted() {
        WorkerGroupManager manager = scenarioManager();
        Supplier<Map<String, ? extends Collection<Long>>> jobsOfGroupA =
                () -> Collections.singletonMap("A", Arrays.asList(11L, 12L));

        WorkerGroupConflictException inUse =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () -> manager.update(WorkerGroupChange.deleteGroup("A"), jobsOfGroupA));
        Assertions.assertTrue(
                inUse.getMessage()
                        .contains("Worker group 'A' is used by running or pending jobs [11, 12]"),
                inUse.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().containsKey("A"));

        // Removing members of a group in use is allowed: running jobs are not touched.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(
                                WorkerGroupChange.setGroup("A", Collections.emptyList()),
                                jobsOfGroupA)
                        .getVersion());

        // A group that no job uses can be deleted.
        Assertions.assertEquals(
                SCENARIO_VERSION + 2,
                manager.update(WorkerGroupChange.deleteGroup("B"), jobsOfGroupA).getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("B"));
    }

    @Test
    public void testDeletionIsRefusedWhileTheJobsInUseAreNotKnown() {
        WorkerGroupManager manager = scenarioManager();

        // A master that is still restoring jobs cannot say which groups are in use.
        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () ->
                        manager.update(
                                WorkerGroupChange.deleteGroup("B"),
                                () -> {
                                    throw new WorkerGroupConflictException("still restoring");
                                }));
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().containsKey("B"));
        // The lock must be free again, or every later change and submission would hang.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(WorkerGroupChange.deleteGroup("B"), NO_JOBS).getVersion());
    }

    @Test
    public void testJobsAreOnlyLookedUpWhenAGroupIsDeleted() {
        WorkerGroupManager manager = scenarioManager();
        Supplier<Map<String, ? extends Collection<Long>>> mustNotBeAsked =
                () -> {
                    throw new AssertionError("jobs must not be looked up");
                };

        manager.update(
                WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")),
                mustNotBeAsked);
        manager.update(WorkerGroupChange.addWorker("C", "worker-e"), mustNotBeAsked);
        manager.update(WorkerGroupChange.removeWorker("C", "worker-d"), mustNotBeAsked);
        manager.update(WorkerGroupChange.removeWorker("default", "worker-d"), mustNotBeAsked);
        Assertions.assertEquals(SCENARIO_VERSION + 4, manager.getDefinition().getVersion());
    }

    @Test
    public void testInvalidNamesAreRejected() {
        WorkerGroupManager manager = scenarioManager();

        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("bad name", Collections.singletonList("worker-a")),
                "Invalid worker group name 'bad name'");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup(
                        String.join("", Collections.nCopies(64, "g")),
                        Collections.singletonList("worker-a")),
                "must be 1 to 63 characters long");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("A", Arrays.asList("worker-a", " ")),
                "The member list of worker group 'A' contains an empty worker name");
        // Two names sent as one string could never match a worker.
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("A", Collections.singletonList("worker-a, worker-b")),
                "Invalid worker name 'worker-a, worker-b' in worker group 'A'");
        // A name with a slash could not be addressed in a request path.
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.addWorker("A", "rack/worker-d"),
                "a worker name must not contain whitespace or '/'");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.removeWorker("default", ""),
                "The member list of worker group 'default' contains an empty worker name");
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> WorkerGroupChange.deleteGroup(""));

        // Nothing of a rejected change is applied.
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(manager.getGroups().keySet()));
    }

    private static void assertRejected(
            Class<? extends RuntimeException> expectedType,
            WorkerGroupManager manager,
            WorkerGroupChange change,
            String expectedMessage) {
        long versionBefore = manager.getDefinition().getVersion();
        RuntimeException error =
                Assertions.assertThrows(expectedType, () -> manager.update(change, NO_JOBS));
        Assertions.assertTrue(error.getMessage().contains(expectedMessage), error.getMessage());
        Assertions.assertEquals(versionBefore, manager.getDefinition().getVersion());
    }

    @Test
    public void testChangeIsRejectedWhileDisabled() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = new WorkerGroupManager(false, () -> store);
        manager.load();

        IllegalArgumentException disabled =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.setGroup(
                                                "A", Collections.singletonList("worker-a")),
                                        NO_JOBS));
        Assertions.assertTrue(
                disabled.getMessage().contains("Worker groups are not enabled on this cluster"),
                disabled.getMessage());
        Assertions.assertEquals(0, store.writes.get());
    }

    @Test
    public void testFailedWriteKeepsTheCurrentDefinition() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);
        store.failWrites = true;

        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        manager.update(
                                WorkerGroupChange.setGroup(
                                        "C", Collections.singletonList("worker-d")),
                                NO_JOBS));

        // The master must keep scheduling with what a master taking over would read.
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("C"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), manager.getExcludedFromDefault());
    }

    @Test
    public void testUnreadableStoredDefinitionIsTreatedAsEmptyAndCanBeReplaced() {
        InMemoryStore store = new InMemoryStore();
        store.definition = "{\"groups\": {\"bad name\": [\"worker-a\"]}";

        WorkerGroupManager manager = enabledManager(store);
        Assertions.assertEquals(0, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().isEmpty());

        manager.update(
                WorkerGroupChange.setGroup("A", Collections.singletonList("worker-a")), NO_JOBS);
        WorkerGroupManager nextMaster = enabledManager(store);
        Assertions.assertEquals(1, nextMaster.getDefinition().getVersion());
        Assertions.assertEquals(
                Collections.singletonList("A"), new ArrayList<>(nextMaster.getGroups().keySet()));
    }

    @Test
    public void testStoredDefinitionSurvivesUnknownFields() {
        WorkerGroupDefinition definition =
                WorkerGroupDefinition.of(
                        7, scenarioGroups(), Collections.singletonList("worker-c"));
        Assertions.assertEquals(
                "{\"version\":7,\"groups\":{\"A\":[\"worker-a\",\"worker-b\"],"
                        + "\"B\":[\"worker-b\",\"worker-c\"]},"
                        + "\"excludedFromDefault\":[\"worker-c\"]}",
                definition.toJson());

        // A node of an older version must be able to read a document written by a newer one.
        WorkerGroupDefinition read =
                WorkerGroupDefinition.fromJson(
                        "{\"version\":7,\"addedLater\":{\"x\":1},"
                                + "\"groups\":{\"A\":[\"worker-a\",\"worker-b\"],"
                                + "\"B\":[\"worker-b\",\"worker-c\"]},"
                                + "\"excludedFromDefault\":[\"worker-c\"]}");
        Assertions.assertEquals(7, read.getVersion());
        Assertions.assertTrue(read.hasSameMembership(definition));
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(read.getGroups().keySet()));
    }

    @Test
    public void testHeldDefinitionMakesAChangeWaitUntilItIsReleased() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        AtomicReference<Map<String, List<Long>>> registeredJobs =
                new AtomicReference<>(Collections.emptyMap());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<WorkerGroupDefinition> deletion;
            // A submission checked that group A exists and has not registered its job yet.
            try (WorkerGroupManager.DefinitionHold ignored = manager.holdDefinition()) {
                manager.checkJobWorkerGroup(
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"));
                deletion =
                        executor.submit(
                                () ->
                                        manager.update(
                                                WorkerGroupChange.deleteGroup("A"),
                                                registeredJobs::get));
                Assertions.assertThrows(
                        TimeoutException.class, () -> deletion.get(300, TimeUnit.MILLISECONDS));
                registeredJobs.set(Collections.singletonMap("A", Collections.singletonList(42L)));
            }
            // The deletion runs after the registration, sees the job and is rejected.
            ExecutionException rejected =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> deletion.get(10, TimeUnit.SECONDS));
            Assertions.assertTrue(
                    rejected.getCause() instanceof WorkerGroupConflictException,
                    String.valueOf(rejected.getCause()));
            Assertions.assertTrue(manager.getGroups().containsKey("A"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testDisabledManagerHoldsNothing() {
        // The shared disabled manager must not make submissions of different clusters contend.
        try (WorkerGroupManager.DefinitionHold first =
                        WorkerGroupManager.DISABLED.holdDefinition();
                WorkerGroupManager.DefinitionHold second =
                        WorkerGroupManager.DISABLED.holdDefinition()) {
            Assertions.assertSame(first, second);
        }
    }
}
