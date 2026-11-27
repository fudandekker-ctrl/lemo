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
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <typeinfo>
namespace lemo::execution {
SortExec::Prepared SortExec::prepare(PlanningOwnerAccess &access,
        catalyst::SortOrder::Ordering order, bool global, Ptr child, int32_t frequency) {
    return prepare(access, std::move(order), global, child, frequency, CopySession{QueryExecutionSession::active_session()});
}
SortExec::Prepared SortExec::prepare(PlanningOwnerAccess &access,
        catalyst::SortOrder::Ordering order, bool global, Ptr child, int32_t frequency, CopySession captured) {
    const auto conf = captured.session ? captured.session->sql_conf() : sql::internal::SQLConf::get();
    if (!conf) throw std::logic_error("SortExec requires the actual SQLConf");
    const bool radix = conf->enable_radix_sort();
    StoredOrder stored;
    stored.reserve(order.size());
    for (auto key : order) {
        if (!key) throw std::invalid_argument("Sort requires SortOrder expressions");
        stored.push_back(access.member(key));
    }
    return {{prepare_base(access, std::move(child)), {std::move(stored), global, frequency, radix, access.member(captured.session)}}};
}
SortExec::SortExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Shape(access, std::move(args.base)), fields_(std::move(args.fields)),
      metrics_(std::make_tuple(std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
SortExec::CopySession SortExec::copy_session() const {
    auto captured = metric_session();
    return {captured ? captured : QueryExecutionSession::active_session()};
}
metric::SQLMetricMap SortExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = metric_session();
    if (!session) throw std::logic_error("SortExec metrics require the captured Session");
    const auto context = [&] {
        auto actual = session->spark_context();
        if (!actual) throw std::logic_error("SortExec metrics require the actual SparkContext");
        return actual;
    };
    metric::SQLMetricMap result{
        {"sortTime", metric::SQLMetrics::create_timing_metric(*context(), "sort time")},
        {"peakMemory", metric::SQLMetrics::create_size_metric(*context(), "peak memory")},
        {"spillSize", metric::SQLMetrics::create_size_metric(*context(), "spill size")}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
std::vector<PlanningBorrow<const catalyst::Distribution>> SortExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    if (global()) return {catalyst::NodeFactory<catalyst::OrderedDistribution>::make(access, sort_order())};
    return {catalyst::NodeFactory<catalyst::UnspecifiedDistribution>::make(access)};
}
std::string SortExec::arg_string(size_t fields) const {
    const auto order = sort_order();
    std::string result;
    for (size_t i = 0; i < std::min(fields, order.size()); ++i) {
        if (i) result += ", ";
        result += order[i]->simple_string(fields);
    }
    return result + (global() ? ", true" : ", false");
}
SparkPlan::JsonFields SortExec::json_fields() const {
    return {{"global", global() ? "true" : "false"}, {"testSpillFrequency", std::to_string(test_spill_frequency())}};
}
SparkPlan::Ptr SortExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Sort requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SortExec>::make(access, sort_order(), global(), children[0], test_spill_frequency(), copy_session());
}
SparkPlan::Ptr SortExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::SortOrder::Ordering order;
    for (auto expression : expressions) {
        auto key = access.cast<const catalyst::SortOrder>(expression);
        if (!key) throw std::invalid_argument("Sort requires SortOrder expressions");
        order.push_back(key);
    }
    return catalyst::NodeFactory<SortExec>::make(access, std::move(order), global(), child(), test_spill_frequency(), copy_session());
}
bool SortExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SortExec &>(plan);
    const auto order = sort_order(), theirs = other.sort_order();
    if (global() != other.global() || test_spill_frequency() != other.test_spill_frequency() || order.size() != theirs.size()) return false;
    for (size_t i = 0; i < order.size(); ++i) if (!order[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t SortExec::parameter_hash() const {
    size_t hash = test_spill_frequency();
    hash = hash * 31 + global();
    for (auto key : sort_order()) hash = hash * 31 + key->hash_code();
    return hash;
}
CodegenSupport::InputRDDs SortExec::input_rdds() const {
    auto access = catalyst::CurrentAccess::get();
    auto role = access.cast<const CodegenSupport>(child());
    if (!role) throw std::bad_cast();
    return role->input_rdds();
}
std::string SortExec::do_produce(Context &) const {
    throw std::logic_error("SortExec doProduce is not implemented (definition-only translation)");
}
std::string SortExec::do_consume(Context &, const ExprCodes &, ExprCode) const {
    throw std::logic_error("SortExec doConsume is not implemented (definition-only translation)");
}
PlanningRDD::Ptr SortExec::do_execute() const {
    auto access = catalyst::CurrentAccess::get();
    auto result = rdd_backend()->sort(access.cast<const SortExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Sort RDD backend returned null");
    return result;
}
} // namespace lemo::execution
