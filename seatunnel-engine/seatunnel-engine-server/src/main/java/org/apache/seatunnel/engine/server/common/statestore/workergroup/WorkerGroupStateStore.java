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

package org.apache.seatunnel.engine.server.common.statestore.workergroup;

/**
 * Store for the worker group definition of the cluster.
 *
 * <p>The definition decides which workers a job may be placed on, so a master that takes over must
 * read the same definition the previous master wrote. It is therefore authoritative state and has
 * to be at least as durable as the state of the jobs that name the groups.
 *
 * <p>The whole definition is one document. It is written only by the active master and replaced as
 * a whole, so the store needs no partial updates.
 */
public interface WorkerGroupStateStore {

    /**
     * Reads the stored definition.
     *
     * @return the definition document, or {@code null} when nothing has been stored yet
     */
    String read();

    /**
     * Replaces the stored definition.
     *
     * @param definition the definition document to store
     */
    void write(String definition);
}
