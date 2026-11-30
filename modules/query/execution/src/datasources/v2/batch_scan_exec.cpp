#include "lemo/execution/spark_plan_rdd_backend.hpp"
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
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
BatchScanExec::GCArgs BatchScanExec::prepare(PlanningOwnerAccess &access, Attributes output,
        c::Scan::Ptr scan, Expressions runtime_filters, std::optional<c::SortOrder::Ordering> ordering,
        PlanningBorrow<const c::Table> table, std::optional<Expressions> key_grouped) {
    if (!scan || !table) throw std::invalid_argument("BatchScan requires its Scan and Table");
    if (!runtime_filters.empty()) throw c::UnsupportedScanPath("BatchScan runtime filtering is not installed");
    if (key_grouped && !key_grouped->empty()) throw c::UnsupportedScanPath("BatchScan storage partition joins are not installed");
    if (ordering && !ordering->empty()) throw c::UnsupportedScanPath("BatchScan reported ordering is not installed");
    c::validate_scan_output(*scan, output);
    auto attrs = c::FieldCodec<Attributes>::store(access, output);
    auto filters = c::FieldCodec<Expressions>::store(access, runtime_filters);
    auto orders = c::FieldCodec<std::optional<c::SortOrder::Ordering>>::store(access, ordering);
    auto keys = c::FieldCodec<std::optional<Expressions>>::store(access, key_grouped);
    auto stored_scan = access.member(scan); auto stored_table = access.member(table);
    return {LeafExecNode::prepare_base(access), {std::move(attrs), stored_scan, std::move(filters),
        std::move(orders), stored_table, std::move(keys), nullptr, false, {}, false}};
}
BatchScanExec::BatchScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
c::Batch::Ptr BatchScanExec::batch() const {
    auto access = c::CurrentAccess::get();
    if (!std::get<7>(fields_.get<0>())) {
        auto result = scan()->to_batch();
        if (!result) throw std::invalid_argument("Scan.to_batch returned null");
        auto stored = access.member(result);
        std::get<6>(fields_.get<0>()) = stored;
        std::get<7>(fields_.get<0>()) = true;
    }
    return access.local(std::get<6>(fields_.get<0>()));
}
c::Batch::Partitions BatchScanExec::input_partitions() const {
    auto access = c::CurrentAccess::get();
    if (!std::get<9>(fields_.get<0>())) {
        auto result = batch()->plan_input_partitions();
        std::vector<cppgc::Member<const c::InputPartition>> stored;
        stored.reserve(result.size());
        for (const auto &partition : result) {
            if (!partition) throw std::invalid_argument("Batch returned a null InputPartition");
            stored.push_back(access.member(partition));
        }
        std::get<8>(fields_.get<0>()).swap(stored);
        std::get<9>(fields_.get<0>()) = true;
    }
    return c::FieldRead<std::vector<cppgc::Member<const c::InputPartition>>>::read(access, std::get<8>(fields_.get<0>()));
}
std::vector<c::Batch::Partitions> BatchScanExec::partitions() const {
    std::vector<c::Batch::Partitions> result;
    for (const auto &partition : input_partitions()) result.push_back({partition});
    return result;
}
std::string BatchScanExec::arg_string(int32_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) result += ", "; result += output()[i]->simple_string(fields);
    }
    return result + "] " + scan()->description() + " RuntimeFilters: []";
}
SparkPlan::JsonFields BatchScanExec::json_fields() const {
    return {{"scan", quote_json(scan()->description())}, {"table", quote_json(table()->name())},
        {"runtimeFilters", "[]"}};
}
SparkPlan::Ptr BatchScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BatchScan has no physical children");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<BatchScanExec>::make(access, output(), scan(), runtime_filters(), ordering(), table(), key_grouped_partitioning());
}
SparkPlan::Ptr BatchScanExec::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    if (expressions.size() != this->output().size()) throw std::invalid_argument("BatchScan output expression arity");
    for (const auto &expression : expressions) {
        auto attribute = c::CurrentAccess::get().cast<const c::AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("BatchScan output requires AttributeReference");
        output.push_back(std::move(attribute));
    }
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<BatchScanExec>::make(access, std::move(output), scan(), runtime_filters(), ordering(), table(), key_grouped_partitioning());
}
bool BatchScanExec::same_parameters(const SparkPlan &plan) const {
    // Source equality/hash deliberately identify the resulting Batch rather than
    // diagnostic output/table fields. Hash/equality may initialize batch, as source.
    return batch() == static_cast<const BatchScanExec &>(plan).batch();
}
size_t BatchScanExec::parameter_hash() const {
    const auto value = batch();
    return std::hash<const c::Batch *>{}(value ? &*value : nullptr);
}
SparkPlan::Ptr BatchScanExec::do_canonicalize() const {
    Attributes output;
    for (const auto &attribute : this->output()) {
        auto normalized = c::CurrentAccess::get().cast<const c::AttributeReference>(normalize_expressions(attribute, this->output()));
        if (!normalized) throw std::logic_error("BatchScan canonicalization lost AttributeReference");
        output.push_back(std::move(normalized));
    }
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<BatchScanExec>::make(access, std::move(output), scan(), runtime_filters(), ordering(), table(), key_grouped_partitioning());
}
PlanningRDD::Ptr BatchScanExec::do_execute() const {
    auto result = rdd_backend()->data_source(c::CurrentAccess::get().cast<const BatchScanExec>(self()));
    if (!result) throw std::logic_error("Scan RDD backend returned null");
    return result;
}
PlanningRDD::Ptr BatchScanExec::do_execute_columnar() const {
    throw c::UnsupportedScanPath("BatchScan requires the distributed native Task input backend");
}
} // namespace lemo::execution::datasources::v2
