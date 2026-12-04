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
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * Decides which registered workers a job may use, based on the worker group named by the job.
 *
 * <p>A group only narrows the candidate workers of a slot request. It never counts slots: a slot is
 * still granted by the worker that owns it, so a worker shared by several groups cannot hand out
 * the same slot twice.
 *
 * <p>Membership is owned by the master. The groups are not configured in a file: they are changed
 * through {@link #update} and kept in the cluster state, from which a master that takes over reads
 * them with {@link #load()}. Readers always see one complete {@link WorkerGroupDefinition}.
 */
@Slf4j
public class WorkerGroupManager {

    /** The built-in group used by jobs that do not name a group. */
    public static final String DEFAULT_GROUP = WorkerGroupConfig.DEFAULT_GROUP;

    /** A manager for resource managers that do not support worker groups. */
    public static final WorkerGroupManager DISABLED = new WorkerGroupManager(false, () -> null);

    private static final DefinitionHold NO_HOLD = () -> {};

    private final boolean enabled;

    private final Supplier<WorkerGroupStateStore> storeSupplier;

    /**
     * Orders updates against job submissions. It is fair, so that a steady stream of submissions
     * cannot keep an update waiting forever.
     */
    private final ReentrantReadWriteLock definitionLock = new ReentrantReadWriteLock(true);

    private volatile WorkerGroupDefinition definition = WorkerGroupDefinition.EMPTY;

    /**
     * Creates a manager. Nothing is read until {@link #load()} is called.
     *
     * @param enabled whether worker groups affect scheduling on this cluster
     * @param storeSupplier supplies the store of the definition; only used while enabled, and not
     *     before the first load or update
     */
    public WorkerGroupManager(boolean enabled, Supplier<WorkerGroupStateStore> storeSupplier) {
        this.enabled = enabled;
        this.storeSupplier = storeSupplier;
    }

    /**
     * Reads the stored definition. It is called when this node becomes the active master, before
     * any job is scheduled, so that the new master continues with the groups the previous master
     * wrote. Nothing is stored on a cluster that never defined a group, and the definition is then
     * empty: every registered worker belongs to the built-in default group.
     *
     * <p>A stored document that cannot be read is reported and treated as empty. The next change is
     * applied to that empty definition and replaces the document.
     */
    public void load() {
        if (!enabled) {
            return;
        }
        String stored = storeSupplier.get().read();
        WorkerGroupDefinition loaded = WorkerGroupDefinition.EMPTY;
        if (stored != null) {
            try {
                loaded = WorkerGroupDefinition.fromJson(stored);
            } catch (IllegalArgumentException e) {
                log.error(
                        "The stored worker group definition cannot be read and is ignored, so no "
                                + "worker group is defined and no worker is excluded from '{}' "
                                + "until the definition is written again. Stored document: {}",
                        DEFAULT_GROUP,
                        stored,
                        e);
            }
        }
        definitionLock.writeLock().lock();
        try {
            definition = loaded;
        } finally {
            definitionLock.writeLock().unlock();
        }
        log.info(
                "Worker groups are enabled, definition version {}: groups {}, workers excluded "
                        + "from '{}': {}",
                loaded.getVersion(),
                loaded.getGroups(),
                DEFAULT_GROUP,
                loaded.getExcludedFromDefault());
    }

    /**
     * Applies one change to the definition: it creates, replaces or deletes one group, or adds one
     * worker to a group or removes it.
     *
     * <p>Changes are applied one after another, so two administrators who change different groups
     * or workers at the same time both succeed. A change that is {@link WorkerGroupChange#basedOn
     * based on a version} is applied only while the definition is still at that version. Running
     * jobs are not touched: the new definition is used by slot requests made after this method
     * returns. A group that jobs still use cannot be deleted, because those jobs could never be
     * placed again.
     *
     * @param change the change to apply
     * @param jobsByGroup supplies the ids of the running and pending jobs of each group; only
     *     consulted when the change deletes a group
     * @return the definition that is in effect after the call; the current one, unchanged, when the
     *     change asks for what is already there
     * @throws IllegalArgumentException if worker groups are disabled or the change is malformed
     * @throws WorkerGroupNotFoundException if the group is not defined, or the worker to remove is
     *     not a member of the group
     * @throws WorkerGroupConflictException if the change is based on another version, or deletes a
     *     group that jobs still use
     */
    public WorkerGroupDefinition update(
            WorkerGroupChange change,
            Supplier<Map<String, ? extends Collection<Long>>> jobsByGroup) {
        if (!enabled) {
            throw new IllegalArgumentException(
                    String.format(
                            "Worker groups are not enabled on this cluster. Set `%s.%s: true` in "
                                    + "seatunnel.yaml of the master nodes.",
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP.key(),
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED
                                    .key()));
        }
        definitionLock.writeLock().lock();
        try {
            WorkerGroupDefinition current = definition;
            Long expectedVersion = change.getExpectedVersion();
            if (expectedVersion != null && expectedVersion != current.getVersion()) {
                throw new WorkerGroupConflictException(
                        String.format(
                                "The worker group definition is at version %d, but the request is "
                                        + "based on version %d. Read the definition again and "
                                        + "repeat the change.",
                                current.getVersion(), expectedVersion));
            }
            WorkerGroupDefinition requested = change.applyTo(current);
            if (current.hasSameMembership(requested)) {
                return current;
            }
            Set<String> deletedGroups = new LinkedHashSet<>(current.getGroups().keySet());
            deletedGroups.removeAll(requested.getGroups().keySet());
            if (!deletedGroups.isEmpty()) {
                Map<String, ? extends Collection<Long>> usedGroups = jobsByGroup.get();
                for (String deletedGroup : deletedGroups) {
                    Collection<Long> jobIds = usedGroups.get(deletedGroup);
                    if (jobIds != null && !jobIds.isEmpty()) {
                        throw new WorkerGroupConflictException(
                                String.format(
                                        "Worker group '%s' is used by running or pending jobs %s "
                                                + "and cannot be deleted. Stop these jobs first.",
                                        deletedGroup, jobIds));
                    }
                }
            }
            WorkerGroupDefinition next = requested.withVersion(current.getVersion() + 1);
            // Store first: if the write fails, this master keeps scheduling with the definition
            // that a master taking over would also read.
            storeSupplier.get().write(next.toJson());
            definition = next;
            log.info(
                    "Worker group definition changed from version {} to {} by [{}]: groups {} -> "
                            + "{}, workers excluded from '{}': {} -> {}",
                    current.getVersion(),
                    next.getVersion(),
                    change,
                    current.getGroups(),
                    next.getGroups(),
                    DEFAULT_GROUP,
                    current.getExcludedFromDefault(),
                    next.getExcludedFromDefault());
            return next;
        } finally {
            definitionLock.writeLock().unlock();
        }
    }

    /**
     * Keeps the definition from changing until the returned hold is closed.
     *
     * <p>A job submission holds the definition from the moment it checks that its group exists
     * until the job is registered. A change that deletes the group therefore runs either before the
     * check, and the submission is rejected, or after the registration, and the deletion is
     * rejected. Changes wait meanwhile; submissions do not block each other.
     *
     * @return a hold to close in a finally block or with try-with-resources; it does nothing when
     *     worker groups are disabled
     */
    public DefinitionHold holdDefinition() {
        if (!enabled) {
            return NO_HOLD;
        }
        definitionLock.readLock().lock();
        return definitionLock.readLock()::unlock;
    }

    /** Releases a hold taken with {@link #holdDefinition()}. */
    public interface DefinitionHold extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * Tells whether worker groups affect scheduling. When this returns false, callers must behave
     * exactly as if the feature did not exist.
     */
    public boolean isEnabled() {
        return enabled;
    }

    /** Returns the definition that is in effect now. */
    public WorkerGroupDefinition getDefinition() {
        return definition;
    }

    /**
     * Returns the defined groups and their member names. The built-in default group is not part of
     * the result because its members are every registered worker that is not excluded.
     *
     * @return an unmodifiable view in the order the groups were defined
     */
    public Map<String, Set<String>> getGroups() {
        return definition.getGroups();
    }

    /** Returns the names of the workers that are kept out of the built-in default group. */
    public Set<String> getExcludedFromDefault() {
        return definition.getExcludedFromDefault();
    }

    /**
     * Reads the worker group of a job from its {@code env} options.
     *
     * @param envOptions the job's env options, may be null
     * @return the named group, or the built-in default group when the option is absent or blank
     */
    public static String resolveJobWorkerGroup(Map<String, Object> envOptions) {
        Object value =
                envOptions == null ? null : envOptions.get(EnvCommonOptions.WORKER_GROUP.key());
        return normalize(value == null ? null : String.valueOf(value));
    }

    /** Maps a missing or blank group name to the built-in default group. */
    public static String normalize(String workerGroup) {
        return workerGroup == null || workerGroup.trim().isEmpty()
                ? DEFAULT_GROUP
                : workerGroup.trim();
    }

    /**
     * Validates the worker group of a job at submission.
     *
     * <p>Rejecting early keeps a job with a misspelled group from waiting forever, and keeps a job
     * that asks for a group from silently running anywhere when the feature is disabled.
     *
     * @param envOptions the job's env options, may be null
     * @throws JobException if the job names a group while the feature is disabled, or names a group
     *     that is not defined
     */
    public void checkJobWorkerGroup(Map<String, Object> envOptions) {
        String workerGroup = resolveJobWorkerGroup(envOptions);
        if (DEFAULT_GROUP.equals(workerGroup)) {
            return;
        }
        if (!enabled) {
            throw new JobException(
                    String.format(
                            "The job sets `%s = \"%s\"`, but worker groups are not enabled on this "
                                    + "cluster. Set `%s.%s: true` in seatunnel.yaml of the master "
                                    + "nodes, or remove the option from the job.",
                            EnvCommonOptions.WORKER_GROUP.key(),
                            workerGroup,
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP.key(),
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED
                                    .key()));
        }
        Map<String, Set<String>> groups = definition.getGroups();
        if (!groups.containsKey(workerGroup)) {
            throw new JobException(
                    String.format(
                            "The job sets `%s = \"%s\"`, but this worker group is not defined. "
                                    + "Defined worker groups: %s and the built-in '%s'.",
                            EnvCommonOptions.WORKER_GROUP.key(),
                            workerGroup,
                            groups.keySet(),
                            DEFAULT_GROUP));
        }
    }

    /**
     * Returns the name that identifies a worker in group definitions.
     *
     * @param workerProfile profile reported by the worker
     * @return the configured {@code worker-name}, or {@code host:port} of the worker when it has no
     *     configured name
     */
    public static String workerName(WorkerProfile workerProfile) {
        Map<String, String> attributes = workerProfile.getAttributes();
        String configuredName =
                attributes == null ? null : attributes.get(Constant.WORKER_NAME_ATTRIBUTE);
        if (configuredName != null && !configuredName.isEmpty()) {
            return configuredName;
        }
        Address address = workerProfile.getAddress();
        return address.getHost() + ":" + address.getPort();
    }

    /**
     * Tells whether a worker name belongs to a group.
     *
     * @param workerGroup group name; null or blank means the built-in default group
     * @param workerName name as returned by {@link #workerName(WorkerProfile)}
     * @return true for a listed member of a defined group, or for any worker that is not excluded
     *     from the built-in default group; false for an undefined group
     */
    public boolean isMember(String workerGroup, String workerName) {
        return isMember(definition, workerGroup, workerName);
    }

    private static boolean isMember(
            WorkerGroupDefinition definition, String workerGroup, String workerName) {
        String group = normalize(workerGroup);
        if (DEFAULT_GROUP.equals(group)) {
            return !definition.getExcludedFromDefault().contains(workerName);
        }
        Set<String> members = definition.getGroups().get(group);
        return members != null && members.contains(workerName);
    }

    /**
     * Returns the groups a worker name belongs to, including the built-in default group.
     *
     * @param workerName name as returned by {@link #workerName(WorkerProfile)}
     * @return group names in the order the groups were defined, the built-in default group first
     */
    public List<String> groupsOf(String workerName) {
        // Read once, so that an update in between cannot mix two versions in one answer.
        WorkerGroupDefinition current = definition;
        List<String> memberOf = new ArrayList<>();
        if (isMember(current, DEFAULT_GROUP, workerName)) {
            memberOf.add(DEFAULT_GROUP);
        }
        current.getGroups()
                .forEach(
                        (group, members) -> {
                            if (members.contains(workerName)) {
                                memberOf.add(group);
                            }
                        });
        return memberOf;
    }

    /**
     * Resolves which registered worker owns each worker name.
     *
     * <p>Names are expected to be unique. If two registered workers report the same name, the one
     * that joined the cluster first keeps it and the other one is left out, so it is not scheduled
     * until the first one leaves. Using the cluster join order keeps the decision the same on every
     * master without storing registration history.
     *
     * @param workers currently registered workers
     * @param clusterJoinOrder supplies member addresses in the order they joined the cluster; only
     *     consulted when a name is reported more than once
     * @return worker name to the worker that owns it
     */
    public Map<String, WorkerProfile> resolveNameOwners(
            Collection<WorkerProfile> workers, Supplier<List<Address>> clusterJoinOrder) {
        Map<String, WorkerProfile> owners = new LinkedHashMap<>();
        Map<Address, Integer> joinRank = null;
        for (WorkerProfile worker : workers) {
            String name = workerName(worker);
            WorkerProfile owner = owners.get(name);
            if (owner == null) {
                owners.put(name, worker);
                continue;
            }
            if (joinRank == null) {
                joinRank = rank(clusterJoinOrder.get());
            }
            if (joinedEarlier(worker.getAddress(), owner.getAddress(), joinRank)) {
                owners.put(name, worker);
            }
        }
        return owners;
    }

    /**
     * Narrows registered workers to the members of a group.
     *
     * @param workerGroup group name; null or blank means the built-in default group
     * @param workers currently registered workers
     * @param clusterJoinOrder supplies member addresses in the order they joined the cluster
     * @return the workers that own their name and are members of the group; empty for an undefined
     *     group
     */
    public List<WorkerProfile> filterMembers(
            String workerGroup,
            Collection<WorkerProfile> workers,
            Supplier<List<Address>> clusterJoinOrder) {
        // Read once, so that every worker is judged against the same version.
        WorkerGroupDefinition current = definition;
        List<WorkerProfile> members = new ArrayList<>();
        resolveNameOwners(workers, clusterJoinOrder)
                .forEach(
                        (name, worker) -> {
                            if (isMember(current, workerGroup, name)) {
                                members.add(worker);
                            }
                        });
        return members;
    }

    private static Map<Address, Integer> rank(List<Address> clusterJoinOrder) {
        Map<Address, Integer> joinRank = new HashMap<>();
        for (int i = 0; i < clusterJoinOrder.size(); i++) {
            joinRank.putIfAbsent(clusterJoinOrder.get(i), i);
        }
        return joinRank;
    }

    private static boolean joinedEarlier(
            Address candidate, Address current, Map<Address, Integer> joinRank) {
        int candidateRank = joinRank.getOrDefault(candidate, Integer.MAX_VALUE);
        int currentRank = joinRank.getOrDefault(current, Integer.MAX_VALUE);
        if (candidateRank != currentRank) {
            return candidateRank < currentRank;
        }
        // Neither address is a known member: fall back to a stable order.
        return candidate.toString().compareTo(current.toString()) < 0;
    }
}
