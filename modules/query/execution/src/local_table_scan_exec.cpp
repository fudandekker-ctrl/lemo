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
namespace lemo::execution {
LocalTableScanExec::GCArgs LocalTableScanExec::prepare(PlanningOwnerAccess &access, Attributes output,
        PlanningBorrow<const catalyst::LocalRelationData> rows, PlanningBorrow<const catalyst::SparkDataStream> stream,
        std::optional<int32_t> parallelism) {
    catalyst::LocalRelation::validate_data_output(output, rows);
    if (parallelism && *parallelism <= 0)
        throw std::invalid_argument("LocalTableScan leafNodeDefaultParallelism must be positive");
    auto stored_output = catalyst::FieldCodec<Attributes>::store(access, output);
    auto stored_rows = access.member(rows); auto stored_stream = access.member(stream);
    return {prepare_base(access), {parallelism, std::move(stored_output), stored_rows, stored_stream}};
}
LocalTableScanExec::LocalTableScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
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
PlanningRDD::Ptr LocalTableScanExec::do_execute() const {
    auto result=rdd_backend()->local_table_scan(catalyst::CurrentAccess::get().cast<const LocalTableScanExec>(self()));
    if (!result) throw std::logic_error("LocalTableScan backend returned no actual RDD");
    return result;
}
} // namespace lemo::execution
