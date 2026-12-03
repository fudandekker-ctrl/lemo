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
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include <limits>
namespace lemo::execution {
LocalTableScanExec::GCArgs LocalTableScanExec::prepare(PlanningOwnerAccess &access, Attributes output,
        PlanningBorrow<const catalyst::LocalRelationData> rows, PlanningBorrow<const catalyst::SparkDataStream> stream,
        std::optional<int32_t> parallelism) {
    catalyst::LocalRelation::validate_data_output(output, rows);
    if (parallelism && *parallelism <= 0)
        throw std::invalid_argument("LocalTableScan leafNodeDefaultParallelism must be positive");
    auto stored_output = catalyst::FieldCodec<Attributes>::store(access, output);
    auto stored_rows = access.member(rows); auto stored_stream = access.member(stream);
    return {prepare_base(access), {parallelism, std::move(stored_output), stored_rows, stored_stream},
        access.member(QueryExecutionSession::active_session())};
}
LocalTableScanExec::LocalTableScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Shape(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))),
      metrics_(std::make_tuple(args.session, std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
metric::SQLMetricMap LocalTableScanExec::metrics() const {
    auto &cached = metrics_.get<1>();
    if (!cached) {
        const auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
        if (!session) throw std::logic_error("LocalTableScan metrics require their captured Session");
        const auto context = session->spark_context();
        if (!context) throw std::logic_error("LocalTableScan metrics require the actual SparkContext");
        metric::SQLMetricMap result{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
        cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    }
    return cached->get().get();
}
CollectedPlanResult::Ptr LocalTableScanExec::direct_result() const {
    if (get_stream()) throw std::invalid_argument("LocalTableScan direct actions require a batch source");
    const auto self = catalyst::CurrentAccess::get().cast<const LocalTableScanExec>(this->self());
    auto result = rdd_backend()->local_table_result(self);
    if (!result || result->row_count() != row_count())
        throw std::logic_error("LocalTableScan direct backend changed its actual row domain");
    const auto attributes = output();
    if (result->types().size() != attributes.size()) throw std::logic_error("LocalTableScan direct output width differs");
    for (size_t i = 0; i < attributes.size(); ++i)
        if (!result->types()[i].EqualsIncludingCollation(attributes[i]->data_type()))
            throw std::logic_error("LocalTableScan direct output native type differs");
    return result;
}
CollectedPlanResult::Ptr LocalTableScanExec::record_driver_result(CollectedPlanResult::Ptr result) const {
    if (result->row_count() > uint64_t(std::numeric_limits<int64_t>::max()))
        throw std::overflow_error("LocalTableScan direct row count exceeds its SQLMetric domain");
    const auto values = metrics();
    values.at("numOutputRows")->add(int64_t(result->row_count()));
    const auto session = catalyst::CurrentAccess::get().local(metrics_.get<0>());
    const auto context = session->spark_context();
    if (!context) throw std::logic_error("LocalTableScan driver metrics require the actual SparkContext");
    metric::SQLMetrics::post_driver_metric_updates(*context,
        context->get_local_property(SQLExecution::EXECUTION_ID_KEY), values);
    return result;
}
CollectedPlanResult::Ptr LocalTableScanExec::execute_collect() const { return record_driver_result(direct_result()); }
CollectedPlanResult::Ptr LocalTableScanExec::execute_take(int32_t limit) const {
    return record_driver_result(direct_result()->take(limit));
}
CollectedPlanResult::Ptr LocalTableScanExec::execute_tail(int32_t limit) const {
    return record_driver_result(direct_result()->tail(limit));
}
std::string LocalTableScanExec::arg_string(int32_t fields) const {
    std::string result = row_count() == 0 ? "<empty>, [" : "[";
    for (size_t i = 0; i < output().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) result += ',';
        result += output()[i]->simple_string(fields);
    }
    return result + ']';
}
SparkPlan::Ptr LocalTableScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LocalTableScan has no children");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<LocalTableScanExec>::make(access, output(), rows(), get_stream(), leaf_node_default_parallelism());
}
SparkPlan::Ptr LocalTableScanExec::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    if (expressions.size() != this->output().size()) throw std::invalid_argument("LocalTableScan output expression arity");
    for (const auto &expression : expressions) {
        auto attribute = catalyst::CurrentAccess::get().cast<const catalyst::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("LocalTableScan requires Attributes");
        output.push_back(std::move(attribute));
    }
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<LocalTableScanExec>::make(access, output, rows(), get_stream(), leaf_node_default_parallelism());
}
bool LocalTableScanExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const LocalTableScanExec &>(plan);
    if (leaf_node_default_parallelism() != other.leaf_node_default_parallelism()) return false;
    if (get_stream() != other.get_stream() || output().size() != other.output().size() || row_count() != other.row_count()) return false;
    for (size_t i = 0; i < output().size(); ++i) if (!output()[i]->fast_equals(*other.output()[i])) return false;
    return row_count() == 0 || rows() == other.rows() || rows()->equals(*other.rows());
}
size_t LocalTableScanExec::parameter_hash() const {
    const auto stream = get_stream();
    size_t hash = row_count() ^ std::hash<const catalyst::SparkDataStream *>{}(stream ? &*stream : nullptr);
    hash=hash*31+std::hash<int32_t>{}(leaf_node_default_parallelism().value_or(0));
    for (const auto &attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
SparkPlan::Ptr LocalTableScanExec::do_canonicalize() const {
    const auto normalized = catalyst::CurrentAccess::get().cast<const LocalTableScanExec>(SparkPlan::do_canonicalize());
    if (!normalized) throw std::logic_error("LocalTableScan canonicalization lost its node type");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<LocalTableScanExec>::make(access, normalized->output(), normalized->rows(), PlanningBorrow<const catalyst::SparkDataStream>{}, leaf_node_default_parallelism());
}
PlanningRDD::Ptr LocalTableScanExec::input_rdd() const {
    return input_rdd_.get([&] {
        auto result=rdd_backend()->local_table_scan(catalyst::CurrentAccess::get().cast<const LocalTableScanExec>(self()));
        if (!result) throw std::logic_error("LocalTableScan backend returned no actual RDD");
        return result;
    });
}
PlanningRDD::Ptr LocalTableScanExec::do_execute() const { return input_rdd(); }
} // namespace lemo::execution
