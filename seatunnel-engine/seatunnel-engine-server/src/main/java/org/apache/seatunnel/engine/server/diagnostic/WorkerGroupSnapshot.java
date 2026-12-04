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

package org.apache.seatunnel.engine.server.diagnostic;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** Point-in-time master view of the worker groups and of the workers registered in them. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class WorkerGroupSnapshot implements Serializable {
    private static final long serialVersionUID = 1L;

    /** False when the snapshot could not be read from the active master. */
    private boolean available;

    private long collectedAt;

    /** Whether worker groups affect scheduling on this cluster. */
    private boolean enabled;

    /**
     * Version of the definition the snapshot was built from. It is 0 while nothing has been
     * defined, and it is the value an update has to send back.
     */
    private long version;

    /** The built-in default group first, then the defined groups in the order they were defined. */
    private List<WorkerGroupDiagnostic> groups = new ArrayList<>();

    /** Names of the workers that are kept out of the built-in default group. */
    private List<String> excludedFromDefault = new ArrayList<>();
}
