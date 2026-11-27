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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/cli/native_read_attachments.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace lemo::catalyst { class HintErrorHandler; }
namespace lemo::execution { class SparkPlannerBackend; }
namespace lemo {
// Private entry-layer construction seam; the backend and its GC fields remain
// implementation details of this module.
execution::PlanningBorrow<const execution::SparkPlannerBackend> make_native_read_planner_backend(
    execution::PlanningOwnerAccess &, NativeReadConnectionAttachment,
    execution::PlanningBorrow<const catalyst::HintErrorHandler>, bool require_all_cluster_keys);
} // namespace lemo
