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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include <map>
namespace lemo::catalyst {
struct CTEReferenceInfo {
    PlanningBorrow<const CTERelationDef> cte_def;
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
private:
    struct GCArgs { std::string rule_name; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<InlineCTE>;
    static GCArgs prepare(PlanningOwnerAccess &, bool always_inline = false, bool keep_dangling_relations = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.InlineCTE");
        return {std::move(rule_name), {always_inline, keep_dangling_relations}};
    }
public:
    // An optimizer preference on a fresh definition, never a PG materialization fence.
    inline static const TreeNodeTag<bool> prefer_shared_aggregate{"prefer_shared_aggregate"};
    InlineCTE(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using CTEMap = std::map<int64_t, CTEReferenceInfo>;
    bool should_inline(const CTERelationDef &, int64_t) const;
    static void build_cte_map(const Ptr &, CTEMap &, std::optional<int64_t> = {});
    static void clean_cte_map(CTEMap &);
    Ptr inline_cte(const Ptr &, CTEMap &) const;
private:
    bool always_inline_value() const { return fields_.get<0>(); }
    bool keep_dangling_relations_value() const { return fields_.get<1>(); }
    PlanningFields<bool, bool> fields_;
};
} // namespace lemo::catalyst
