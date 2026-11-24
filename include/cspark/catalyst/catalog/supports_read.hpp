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
#include "cspark/catalyst/catalog/table.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
#include "cspark/catalyst/connector/read/scan_builder.hpp"
namespace cspark::catalyst {
// Fixed SupportsRead.java:33-42. Read support and the BATCH_READ capability are
// separate checks. This factory cannot discover latest during Task replay.
class SupportsRead : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual PlanningBorrow<const ScanBuilder> new_scan_builder(const CaseInsensitiveStringMap &) const = 0;
};
} // namespace cspark::catalyst
