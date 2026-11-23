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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <map>
namespace cspark::catalyst {
struct CTEReferenceInfo {
    std::shared_ptr<const CTERelationDef> cte_def;
    int64_t ref_count = 0;
    std::map<int64_t, int64_t> outgoing_refs;
    bool should_inline = true;
    std::optional<int64_t> container;
    CTEReferenceInfo with_ref_count_increased(int64_t count) const {
        auto copy = *this; copy.ref_count += count; return copy;
    }
    CTEReferenceInfo with_ref_count_decreased(int64_t count) const {
        return with_ref_count_increased(-count);
    }
    void increase_outgoing_ref_count(int64_t id, int64_t count) { outgoing_refs[id] += count; }
};
class InlineCTE final : public Rule<LogicalPlan> {
public:
    explicit InlineCTE(bool always_inline = false, bool keep_dangling_relations = false)
        : Rule("org.apache.spark.sql.catalyst.optimizer.InlineCTE"),
          always_inline_(always_inline), keep_dangling_relations_(keep_dangling_relations) {}
    Ptr apply(const Ptr &) const override;
private:
    using CTEMap = std::map<int64_t, CTEReferenceInfo>;
    bool should_inline(const CTERelationDef &, int64_t) const;
    static void build_cte_map(const Ptr &, CTEMap &, std::optional<int64_t> = {});
    static void clean_cte_map(CTEMap &);
    Ptr inline_cte(const Ptr &, CTEMap &) const;
    const bool always_inline_, keep_dangling_relations_;
};
} // namespace cspark::catalyst
