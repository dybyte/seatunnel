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

package org.apache.seatunnel.engine.server.common.statestore.workergroup.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;

import com.hazelcast.map.IMap;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Hazelcast-backed implementation of {@link WorkerGroupStateStore}.
 *
 * <p>The definition is kept under one key of an IMap, next to the job state. It is replicated to
 * the IMap backups, and written to the external storage when IMap persistence covers the map name.
 *
 * <p>The map is looked up on first use. A cluster that does not use worker groups never creates it,
 * and so does not pay for loading one more map after a restart.
 */
public class HazelcastWorkerGroupStateStore implements WorkerGroupStateStore {

    static final String DEFINITION_KEY = "definition";

    private final Supplier<IMap<String, String>> definitionMapSupplier;

    private volatile IMap<String, String> definitionMap;

    public HazelcastWorkerGroupStateStore(Supplier<IMap<String, String>> definitionMapSupplier) {
        this.definitionMapSupplier =
                Objects.requireNonNull(definitionMapSupplier, "definitionMapSupplier");
    }

    @Override
    public String read() {
        return definitionMap().get(DEFINITION_KEY);
    }

    @Override
    public void write(String definition) {
        definitionMap().put(DEFINITION_KEY, Objects.requireNonNull(definition, "definition"));
    }

    private IMap<String, String> definitionMap() {
        IMap<String, String> map = definitionMap;
        if (map == null) {
            synchronized (this) {
                map = definitionMap;
                if (map == null) {
                    map = definitionMapSupplier.get();
                    definitionMap = map;
                }
            }
        }
        return map;
    }
}
