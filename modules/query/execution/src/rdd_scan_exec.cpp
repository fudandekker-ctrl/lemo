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
// Apache Spark 4.0.1 ExistingRDD.scala:276-327; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include <typeinfo>
namespace lemo::execution {
namespace c = catalyst;
RDDScanExec::GCArgs RDDScanExec::prepare(PlanningOwnerAccess &access) {
    return prepare_fields(access, {}, {}, "OneRowRelation", {}, {}, {}, true);
}
RDDScanExec::GCArgs RDDScanExec::prepare(PlanningOwnerAccess &access, Attributes output,
        PlanningBorrow<const InternalRowRDDDescription> rdd, std::string name, c::PartitioningPtr partitioning,
        c::SortOrder::Ordering ordering, PlanningBorrow<const c::SparkDataStream> stream) {
    if (!rdd) throw std::invalid_argument("RDDScanExec requires its actual RDD description");
    return prepare_fields(access, std::move(output), rdd, std::move(name), partitioning, std::move(ordering), stream, false);
}
RDDScanExec::GCArgs RDDScanExec::prepare_fields(PlanningOwnerAccess &access, Attributes output,
        PlanningBorrow<const InternalRowRDDDescription> rdd, std::string name, c::PartitioningPtr partitioning,
        c::SortOrder::Ordering ordering, PlanningBorrow<const c::SparkDataStream> stream, bool one_row) {
    for (auto attribute : output) if (!attribute) throw std::invalid_argument("RDDScanExec has a null output attribute");
    for (auto order : ordering) if (!order) throw std::invalid_argument("RDDScanExec has a null output ordering");
    if (!partitioning) partitioning = c::NodeFactory<c::UnknownPartitioning>::make(access, 0);
    const auto rdd_name = rdd ? rdd->name() : std::optional<std::string>{};
    const auto display_name = "Scan " + name + (rdd_name ? " " + *rdd_name : "");
    return {prepare_base(access), Fields(std::make_tuple(c::FieldCodec<Attributes>::store(access, output), access.member(rdd),
        std::move(name), access.member(partitioning), c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering),
        access.member(stream), one_row, access.member(QueryExecutionSession::active_session()))), display_name};
}
RDDScanExec::RDDScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Shape(access, std::move(args.base)), fields_(std::move(args.fields)), display_name_(std::make_tuple(std::move(args.display_name))),
      metrics_(std::make_tuple(std::optional<c::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
SparkPlan::Attributes RDDScanExec::output() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, fields_.get<0>());
}
c::SortOrder::Ordering RDDScanExec::output_ordering() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, fields_.get<4>());
}
PlanningRDD::Ptr RDDScanExec::input_rdd() const {
    if (get_stream()) throw std::invalid_argument("RDDScanExec supports batch RDD inputs only");
    return input_rdd_.get([&] {
        auto access = c::CurrentAccess::get();
        auto self = access.cast<const RDDScanExec>(this->self());
        auto result = is_one_row() ? rdd_backend()->one_row(self) : rdd_backend()->rdd_scan(self);
        if (!result) throw std::logic_error("RDDScanExec backend returned no actual RDD");
        return result;
    });
}
metric::SQLMetricMap RDDScanExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (!cached) {
        const auto session = copy_context_session();
        if (!session) throw std::logic_error("RDDScanExec metrics require their captured Session");
        const auto context = session->spark_context();
        if (!context) throw std::logic_error("RDDScanExec metrics require the actual SparkContext");
        metric::SQLMetricMap values{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
        cached.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire(values)));
    }
    return cached->get().get();
}
std::string RDDScanExec::node_name() const { return display_name_.get<0>(); }

std::string RDDScanExec::arg_string(int32_t fields) const {
    std::string result = "["; const auto attributes = output();
    for (size_t i = 0; i < attributes.size() && i < c::diagnostic_field_count(fields); ++i) {
        if (i) result += ','; result += attributes[i]->simple_string(fields);
    }
    return result + ']';
}
std::string RDDScanExec::code_arguments() const {
    return quote_json(name()) + ',' + arg_string(25) + ',' + existing_rdd_description::identity(rdd());
}
SparkPlan::JsonFields RDDScanExec::json_fields() const {
    std::string attributes = "[", ordering = "[";
    for (auto attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    for (auto order : output_ordering()) { if (ordering.size() > 1) ordering += ','; ordering += order->to_json(); }
    auto access = c::CurrentAccess::get(); const auto partitioning = output_partitioning();
    const auto expression = access.cast<const c::Expression>(partitioning);
    const auto part_json = expression ? expression->to_json() : "{\"class\":" + quote_json(typeid(*partitioning).name()) +
        ",\"numPartitions\":" + std::to_string(partitioning->num_partitions()) + '}';
    return {{"output", attributes + ']'}, {"name", quote_json(name())},
        {"rdd", existing_rdd_description::identity(rdd())}, {"outputPartitioning", part_json},
        {"outputOrdering", ordering + ']'}, {"stream", existing_rdd_description::identity(get_stream())},
        {"oneRowAdapter", is_one_row() ? "true" : "false"}};
}
SparkPlan::Expressions RDDScanExec::expression_arguments() const {
    const auto attributes = output(); Expressions result(attributes.begin(), attributes.end());
    if (auto expression = c::CurrentAccess::get().cast<const c::Expression>(output_partitioning())) result.push_back(expression);
    const auto ordering = output_ordering(); result.insert(result.end(), ordering.begin(), ordering.end());
    return result;
}

SparkPlan::Ptr RDDScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("RDDScanExec is a physical leaf");
    auto access = c::CurrentAccess::get();
    if (is_one_row()) return c::NodeFactory<RDDScanExec>::make(access);
    return c::NodeFactory<RDDScanExec>::make(access, output(), rdd(), name(), output_partitioning(), output_ordering(), get_stream());
}
SparkPlan::Ptr RDDScanExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter rewrite(expressions);
    auto attributes = rewrite.rewrite(output()); auto partitioning = output_partitioning();
    auto access = c::CurrentAccess::get();
    if (const auto expression = access.cast<const c::Expression>(partitioning)) {
        partitioning = access.cast<const c::Partitioning>(rewrite.rewrite(expression));
        if (!partitioning) throw std::invalid_argument("RDDScanExec expression rewrite lost its Partitioning role");
    }
    auto ordering = rewrite.rewrite(output_ordering()); rewrite.require_consumed();
    if (is_one_row()) return c::NodeFactory<RDDScanExec>::make(access);
    return c::NodeFactory<RDDScanExec>::make(access, attributes, rdd(), name(), partitioning, ordering, get_stream());
}

bool RDDScanExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const RDDScanExec &>(plan); auto access = c::CurrentAccess::get();
    if (is_one_row() != other.is_one_row() || name() != other.name() ||
            bool(rdd()) != bool(other.rdd()) || (rdd() && !rdd()->same_rdd(*other.rdd())) ||
            bool(get_stream()) != bool(other.get_stream()) ||
            (get_stream() && !access.same_identity(get_stream(), other.get_stream())) ||
            !(*output_partitioning() == *other.output_partitioning())) return false;
    const auto left = output(), right = other.output();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    const auto lo = output_ordering(), ro = other.output_ordering();
    if (lo.size() != ro.size()) return false;
    for (size_t i = 0; i < lo.size(); ++i) if (!lo[i]->fast_equals(*ro[i])) return false;
    return true;
}
size_t RDDScanExec::parameter_hash() const {
    auto access = c::CurrentAccess::get();
    size_t hash = std::hash<std::string>{}(name()) * 31U + is_one_row();
    hash = hash * 31U + (rdd() ? rdd()->rdd_hash() : 0); hash = hash * 31U + (get_stream() ? access.identity_hash(get_stream()) : 0);
    hash = hash * 31U + output_partitioning()->num_partitions();
    for (auto attribute : output()) hash = hash * 31U + attribute->hash_code();
    for (auto order : output_ordering()) hash = hash * 31U + order->hash_code();
    return hash;
}
SparkPlan::Ptr RDDScanExec::do_canonicalize() const {
    auto access = c::CurrentAccess::get();
    const auto normalized = access.cast<const RDDScanExec>(SparkPlan::do_canonicalize());
    if (!normalized) throw std::logic_error("RDDScan canonicalization lost its node type");
    if (is_one_row()) return c::NodeFactory<RDDScanExec>::make(access);
    return c::NodeFactory<RDDScanExec>::make(access, normalized->output(), rdd(), name(),
        normalized->output_partitioning(), normalized->output_ordering(), PlanningBorrow<const c::SparkDataStream>{});
}
} // namespace lemo::execution
