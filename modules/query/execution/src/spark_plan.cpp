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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include <algorithm>
#include <functional>
#include "lemo/execution/subquery.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <atomic>
#include <unordered_set>
#include <limits>

namespace lemo::execution {
namespace c = catalyst;
SparkPlan::Ptr SparkPlan::with_make_copy_context(const std::function<Ptr()> &copy) const {
    auto session = copy_context_session();
    if (!session) return copy();
    auto active = session->activate_query();
    return copy();
}

namespace {
std::atomic<uint32_t> next_plan_id{0};
int32_t new_plan_id() noexcept {
    const auto value = next_plan_id.fetch_add(1, std::memory_order_relaxed);
    return value <= uint32_t(std::numeric_limits<int32_t>::max()) ? static_cast<int32_t>(value) :
        static_cast<int32_t>(static_cast<int64_t>(value) - (int64_t(1) << 32));
}
}
SparkPlan::SparkPlan(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
    : QueryPlan(access, std::move(origin)), fields_(StoredFields{new_plan_id(), false, false, nullptr, {}}) {}
void SparkPlan::Trace(cppgc::Visitor *visitor) const {
    QueryPlan::Trace(visitor);
    fields_.Trace(visitor);
    execute_rdd_.Trace(visitor);
    execute_columnar_rdd_.Trace(visitor);
    execute_broadcast_.Trace(visitor);
}
void SparkPlan::bind_rdd_backend(PlanningBorrow<const SparkPlanRDDBackend> backend) const {
    auto access = c::CurrentAccess::get();
    if (!backend) throw std::invalid_argument("SparkPlan requires a nonnull RDD backend");
    const auto stored = access.member(backend);
    std::vector<const SparkPlan *> nodes;
    std::vector<c::AnyTreeNode::AnyPtr> pending{self()};
    std::unordered_set<const c::AnyTreeNode *> visited;
    while (!pending.empty()) {
        auto tree = std::move(pending.back()); pending.pop_back();
        if (!visited.insert(&*tree).second) continue;
        // The relation displays the cache builder's separately owned plan.
        if (access.cast<const columnar::InMemoryRelation>(tree)) continue;
        // Issued Shuffle Stages retain their original runtime/read source;
        // their historical plan is outside the newly bound suffix.
        if (const auto stage=access.cast<const adaptive::ShuffleQueryStageExec>(tree);
                stage && stage->read_source()) continue;
        // AQE reads use that runtime, while their visible child is still visited.
        if (const auto node=access.cast<const SparkPlan>(tree);
                node && !access.cast<const adaptive::AQEShuffleReadExec>(node)) nodes.push_back(&*node);

        for (const auto &child : tree->inner_children()) pending.push_back(child);
        for (const auto &child : tree->display_children()) pending.push_back(child);
    }
    // Deterministic whole-tree locking: conflicting bindings never leave a
    // partially rebound query. Physical children are immutable at this point.
    std::sort(nodes.begin(), nodes.end(), std::less<const SparkPlan *>{});
    std::vector<std::unique_lock<std::mutex>> locks;
    for (auto *node : nodes) locks.emplace_back(node->rdd_backend_mutex_);
    for (auto *node : nodes) {
        if (node->fields_.get<2>() && (!node->fields_.get<3>() || access.local(node->fields_.get<3>()) != backend))
            throw std::logic_error("SparkPlan RDD binding after execution started");
        if (node->fields_.get<3>() && access.local(node->fields_.get<3>()) != backend)
            throw std::logic_error("SparkPlan has a conflicting RDD backend");
    }
    // Preparation actions may already have executed a subtree. Reaffirming
    // its identical immutable backend is legal; never change a started node.
    for (auto *node : nodes) if (!node->fields_.get<3>()) node->fields_.get<3>() = stored;
}
PlanningBorrow<const SparkPlanRDDBackend> SparkPlan::rdd_backend() const {
    std::lock_guard<std::mutex> lock(rdd_backend_mutex_);
    if (!fields_.get<3>()) throw std::logic_error("SparkPlan native RDD backend unavailable");
    return c::CurrentAccess::get().local(fields_.get<3>());
}
PlanningBorrow<const c::LogicalPlan> SparkPlan::logical_link() const {
    if (auto own = get_tag_value(LOGICAL_PLAN_TAG)) return *own;
    if (auto inherited = get_tag_value(LOGICAL_PLAN_INHERITED_TAG)) return *inherited;
    return {};
}
thread_local SparkPlan::AdaptiveLogicalLinkScope *SparkPlan::adaptive_logical_link_scope_ = nullptr;
SparkPlan::AdaptiveLogicalLinkScope::AdaptiveLogicalLinkScope(PlanningBorrow<const c::LogicalPlan> root,
        PlanningBorrow<const c::LogicalPlan> installed) {
    auto access = c::CurrentAccess::get(); frame_ = access.frame_stamp();
    if (!root) throw std::invalid_argument("AQE logical-link scope requires optimized logical plan");
    (void)access.member(root);
    std::vector<c::LogicalPlan::Ptr> pending{root};
    if (installed && installed != root) {
        (void)access.member(installed);
        pending.push_back(installed);
    }
    std::unordered_set<const c::LogicalPlan *> visited;
    while (!pending.empty()) {
        auto node = pending.back(); pending.pop_back();
        if (!visited.insert(&*node).second) continue;
        if (access.cast<const c::LogicalQueryStage>(node)) stages_.push_back(node);
        pending.insert(pending.end(),node->children().begin(),node->children().end());
        auto subqueries = node->subqueries(); pending.insert(pending.end(),subqueries.begin(),subqueries.end());
        if (auto empty = access.cast<const c::EmptyRelation>(node)) pending.push_back(empty->logical());
    }
    previous_ = adaptive_logical_link_scope_; adaptive_logical_link_scope_ = this;
}
SparkPlan::AdaptiveLogicalLinkScope::~AdaptiveLogicalLinkScope() noexcept {
    if (adaptive_logical_link_scope_ != this) std::terminate();
    adaptive_logical_link_scope_ = previous_;
}
bool SparkPlan::AdaptiveLogicalLinkScope::admits(PlanningBorrow<const c::LogicalPlan> stage) const {
    auto access = c::CurrentAccess::get(); access.check_frame(frame_);
    return std::find(stages_.begin(),stages_.end(),stage) != stages_.end();
}
void SparkPlan::set_logical_link(PlanningBorrow<const c::LogicalPlan> plan) const {
    if (!plan) throw std::invalid_argument("null SparkPlan logical link");
    // Outside the exact owner-local reOptimize scope, adaptive back-links
    // remain guarded. Only actual LogicalQueryStage objects retained by that
    // optimized graph are admitted; reject before mutating any logical tags.
    // EmptyRelation.logical is a retained non-child field. Follow it along
    // with the ordinary LP/subquery graph so it cannot hide a prohibited stage.
    auto access = c::CurrentAccess::get();
    std::vector<c::LogicalPlan::Ptr> pending{plan};
    std::unordered_set<const c::LogicalPlan *> visited;
    while (!pending.empty()) {
        auto node = std::move(pending.back()); pending.pop_back();
        if (!visited.insert(&*node).second) continue;
        if (access.cast<const c::LogicalQueryStage>(node) &&
                (!adaptive_logical_link_scope_ || !adaptive_logical_link_scope_->admits(node)))
            throw std::logic_error("LogicalQueryStage physical back-links require the AQE query ownership adapter");
        pending.insert(pending.end(), node->children().begin(), node->children().end());
        const auto &subqueries = node->subqueries();
        pending.insert(pending.end(), subqueries.begin(), subqueries.end());
        if (const auto empty = access.cast<const c::EmptyRelation>(node)) pending.push_back(empty->logical());
    }
    set_logical_link(std::move(plan), false);
}
void SparkPlan::set_logical_link(PlanningBorrow<const c::LogicalPlan> plan, bool inherited) const {
    if (inherited && get_tag_value(LOGICAL_PLAN_TAG)) return;
    set_tag_value(inherited ? LOGICAL_PLAN_INHERITED_TAG : LOGICAL_PLAN_TAG, plan);
    for (const auto &child : children()) child->set_logical_link(plan, true);
}
c::PartitioningPtr SparkPlan::output_partitioning() const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::UnknownPartitioning>::make(access, 0);
}
std::vector<PlanningBorrow<const c::Distribution>> SparkPlan::required_child_distribution() const {
    auto access = c::CurrentAccess::get();
    const auto count = children().size();
    if (count == 0) return {};
    auto value = c::NodeFactory<c::UnspecifiedDistribution>::make(access);
    return std::vector<PlanningBorrow<const c::Distribution>>(count, value);
}
std::vector<c::SortOrder::Ordering> SparkPlan::required_child_ordering() const { return std::vector<c::SortOrder::Ordering>(children().size()); }
void SparkPlan::reject_canonicalized_execution() const {
    if (is_canonicalized_plan()) throw c::CatalystInternalError("A canonicalized plan is not supposed to be executed.", origin());
}
PlanningRDD::Ptr SparkPlan::execute() const {
    return execute_query([&] { reject_canonicalized_execution(); return execute_rdd_.get([&] { fields_.get<2>() = true; return do_execute(); }); });
}
PlanningRDD::Ptr SparkPlan::execute_columnar() const {
    return execute_query([&] { reject_canonicalized_execution(); return execute_columnar_rdd_.get([&] { fields_.get<2>() = true; return do_execute_columnar(); }); });
}
std::any SparkPlan::execute_broadcast_value() const {
    return execute_broadcast_payload().value();
}
NativeBroadcastPayload SparkPlan::execute_broadcast_payload() const {
    return execute_query([&] { reject_canonicalized_execution(); return execute_broadcast_.get_qualified([&] { fields_.get<2>() = true; return do_execute_broadcast(); }); });
}
SparkPlan::WriteRDDPtr SparkPlan::execute_write(const WriteFilesSpec &spec) const {
    return execute_query([&] { reject_canonicalized_execution(); return do_execute_write(spec); });
}
CollectedPlanResult::Ptr SparkPlan::execute_collect() const {
    reject_canonicalized_execution();
    auto result = rdd_backend()->collect_plan_ready(local_self<SparkPlan>(), execute());
    if (!result) throw std::logic_error("SparkPlan collection backend returned no completed result");
    const auto attrs = output();
    if (result->types().size() != attrs.size()) throw std::logic_error("collected plan result column count differs");
    for (size_t i = 0; i < attrs.size(); ++i)
        if (!attrs[i]->data_type().EqualsIncludingCollation(result->types()[i]))
            throw std::logic_error("collected plan result native type differs");
    return result;
}
CollectedPlanResult::Ptr SparkPlan::execute_take(int32_t count) const {
    reject_canonicalized_execution();
    auto result = rdd_backend()->take_plan_ready(local_self<SparkPlan>(), count == 0 ? PlanningRDD::Ptr{} : execute(), count, false);
    if (!result || result->row_count() > uint64_t(std::max(0, count)))
        throw std::logic_error("SparkPlan take backend returned an invalid completed row domain");
    const auto attrs = output();
    if (result->types().size() != attrs.size()) throw std::logic_error("taken plan result column count differs");
    for (size_t i = 0; i < attrs.size(); ++i)
        if (!attrs[i]->data_type().EqualsIncludingCollation(result->types()[i])) throw std::logic_error("taken plan result native type differs");
    return result;
}
CollectedPlanResult::Ptr SparkPlan::execute_tail(int32_t count) const {
    reject_canonicalized_execution();
    auto result = rdd_backend()->take_plan_ready(local_self<SparkPlan>(), count == 0 ? PlanningRDD::Ptr{} : execute(), count, true);
    if (!result || result->row_count() > uint64_t(std::max(0, count)))
        throw std::logic_error("SparkPlan tail backend returned an invalid completed row domain");
    const auto attrs = output();
    if (result->types().size() != attrs.size()) throw std::logic_error("tail plan result column count differs");
    for (size_t i = 0; i < attrs.size(); ++i)
        if (!attrs[i]->data_type().EqualsIncludingCollation(result->types()[i])) throw std::logic_error("tail plan result native type differs");
    return result;
}
CollectedPlanResult::IteratorPtr SparkPlan::execute_to_iterator() const {
    reject_canonicalized_execution();
    auto result = rdd_backend()->plan_iterator_ready(local_self<SparkPlan>(), execute());
    if (!result) throw std::logic_error("SparkPlan iterator backend returned no actual partition iterator");
    return result;
}
std::pair<uint64_t, CollectedPlanResult::IteratorPtr> SparkPlan::execute_collect_iterator() const {
    // Source getByteArrayRdd().collect() executes the RDD path; it must not
    // dispatch to a command's direct executeCollect completed-row shortcut.
    const auto result = SparkPlan::execute_collect();
    return {result->row_count(), result->to_iterator()};
}
void SparkPlan::reset_metrics() const {
    for (const auto &entry : metrics()) entry.second->reset();
    for (const auto &child : children()) child->reset_metrics();
}
void SparkPlan::prepare() const {
    for (const auto &child : children()) child->prepare();
    std::lock_guard<std::recursive_mutex> lock(preparation_mutex_);
    if (!fields_.get<1>()) {
        prepare_subqueries();
        do_prepare();
        fields_.get<1>() = true;
    }
}
void SparkPlan::prepare_subqueries() const {
    for (const auto &expression : expressions()) {
        const auto subqueries = expression->collect<PlanningBorrow<const ExecSubqueryExpression>>([](const c::Expression::Ptr &e)
            -> std::optional<PlanningBorrow<const ExecSubqueryExpression>> {
                if (auto sub = c::CurrentAccess::get().cast<const ExecSubqueryExpression>(e)) return sub;
                return {};
            });
        for (const auto &subquery : subqueries) {
            subquery->plan()->prepare();
            fields_.get<4>().push_back(c::CurrentAccess::get().member(subquery));
        }
    }
}
void SparkPlan::wait_for_subqueries() const {
    std::lock_guard<std::recursive_mutex> lock(preparation_mutex_);
    for (const auto &subquery : fields_.get<4>()) c::CurrentAccess::get().local(subquery)->update_result();
    fields_.get<4>().clear();
}
PlanningRDD::Ptr SparkPlan::do_execute_columnar() const { throw c::CatalystInternalError("Columnar support mismatch: " + node_name(), origin()); }
std::any SparkPlan::do_execute_broadcast() const { throw std::logic_error("doExecuteBroadcast is not implemented for " + node_name()); }
SparkPlan::WriteRDDPtr SparkPlan::do_execute_write(const WriteFilesSpec &) const { throw c::CatalystInternalError("Write support mismatch: " + node_name(), origin()); }
void SparkPlan::cleanup_resources() const { for (const auto &child : children()) child->cleanup_resources(); }
std::string SparkPlan::format_field(const std::string &name, const Attributes &attributes) {
    if (attributes.empty()) return name + ": []";
    std::string result = name + " [" + std::to_string(attributes.size()) + "]: [";
    for (size_t i = 0; i < attributes.size(); ++i) { if (i) result += ", "; result += attributes[i]->simple_string(); }
    return result + ']';
}
std::string LeafExecNode::verbose_string_with_operator_id(int32_t max_fields) const {
    const auto arguments = arg_string(max_fields);
    return "\n" + formatted_node_name() + "\n" + format_field("Output", output()) + "\n" +
        (arguments.empty() ? "" : "Arguments: " + arguments + "\n");
}
std::optional<std::pair<SparkPlan::Ptr, SparkPlan::Ptr>> UnaryExecNode::unapply(const c::AnyTreeNode::AnyPtr &node) {
    auto plan = c::CurrentAccess::get().cast<const SparkPlan>(node);
    if (!plan || plan->children().size() != 1) return {};
    return std::make_pair(plan, plan->children()[0]);
}
std::string UnaryExecNode::verbose_string_with_operator_id(int32_t max_fields) const {
    const auto arguments = arg_string(max_fields);
    return "\n" + formatted_node_name() + "\n" + format_field("Input", child()->output()) + "\n" +
        (arguments.empty() ? "" : "Arguments: " + arguments + "\n");
}
std::string BinaryExecNode::verbose_string_with_operator_id(int32_t max_fields) const {
    const auto arguments = arg_string(max_fields);
    return "\n" + formatted_node_name() + "\n" + format_field("Left output", left()->output()) + "\n" + format_field("Right output", right()->output()) + "\n" +
        (arguments.empty() ? "" : "Arguments: " + arguments + "\n");
}
} // namespace lemo::execution
