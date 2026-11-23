#include "cspark/execution/spark_plan_rdd_backend.hpp"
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
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
namespace cspark::execution::datasources::v2 {
namespace c = catalyst;
BatchScanExec::BatchScanExec(Attributes output, c::Scan::Ptr scan, Expressions runtime_filters,
    std::optional<c::SortOrder::Ordering> ordering, std::shared_ptr<const c::Table> table,
    std::optional<Expressions> key_grouped_partitioning)
    : output_(std::move(output)), scan_(std::move(scan)), runtime_filters_(std::move(runtime_filters)),
      ordering_(std::move(ordering)), table_(std::move(table)),
      key_grouped_partitioning_(std::move(key_grouped_partitioning)) {
    if (!scan_ || !table_) throw std::invalid_argument("BatchScan requires its Scan and Table");
    if (!runtime_filters_.empty()) throw c::UnsupportedScanPath("BatchScan runtime filtering is not installed");
    if (key_grouped_partitioning_ && !key_grouped_partitioning_->empty())
        throw c::UnsupportedScanPath("BatchScan storage partition joins are not installed");
    if (ordering_ && !ordering_->empty())
        throw c::UnsupportedScanPath("BatchScan reported ordering is not installed");
    c::validate_scan_output(*scan_, output_);
}
const c::Batch::Ptr &BatchScanExec::batch() const {
    // Scala ordinary lazy val retries if toBatch throws. Do not use LazyTry.
    std::call_once(batch_once_, [&] {
        auto result = scan_->to_batch();
        if (!result) throw std::invalid_argument("Scan.to_batch returned null");
        batch_ = std::move(result);
    });
    return batch_;
}
const c::Batch::Partitions &BatchScanExec::input_partitions() const {
    std::call_once(partitions_once_, [&] {
        auto result = batch()->plan_input_partitions();
        for (const auto &partition : result)
            if (!partition) throw std::invalid_argument("Batch returned a null InputPartition");
        input_partitions_ = std::move(result);
    });
    return input_partitions_;
}
std::vector<c::Batch::Partitions> BatchScanExec::partitions() const {
    std::vector<c::Batch::Partitions> result;
    for (const auto &partition : input_partitions()) result.push_back({partition});
    return result;
}
std::string BatchScanExec::arg_string(size_t fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output_.size() && i < fields; ++i) {
        if (i) result += ", "; result += output_[i]->simple_string(fields);
    }
    return result + "] " + scan_->description() + " RuntimeFilters: []";
}
SparkPlan::JsonFields BatchScanExec::json_fields() const {
    return {{"scan", quote_json(scan_->description())}, {"table", quote_json(table_->name())},
        {"runtimeFilters", "[]"}};
}
SparkPlan::Ptr BatchScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BatchScan has no physical children");
    return std::make_shared<BatchScanExec>(output_, scan_, runtime_filters_, ordering_, table_, key_grouped_partitioning_);
}
SparkPlan::Ptr BatchScanExec::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    if (expressions.size() != output_.size()) throw std::invalid_argument("BatchScan output expression arity");
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const c::AttributeReference>(expression);
        if (!attribute) throw std::invalid_argument("BatchScan output requires AttributeReference");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<BatchScanExec>(std::move(output), scan_, runtime_filters_, ordering_, table_, key_grouped_partitioning_);
}
bool BatchScanExec::same_parameters(const SparkPlan &plan) const {
    // Source equality/hash deliberately identify the resulting Batch rather than
    // diagnostic output/table fields. Hash/equality may initialize batch, as source.
    return batch() == static_cast<const BatchScanExec &>(plan).batch();
}
size_t BatchScanExec::parameter_hash() const { return std::hash<const c::Batch *>{}(batch().get()); }
SparkPlan::Ptr BatchScanExec::do_canonicalize() const {
    Attributes output;
    for (const auto &attribute : output_) {
        auto normalized = std::dynamic_pointer_cast<const c::AttributeReference>(normalize_expressions(attribute, output_));
        if (!normalized) throw std::logic_error("BatchScan canonicalization lost AttributeReference");
        output.push_back(std::move(normalized));
    }
    return std::make_shared<BatchScanExec>(std::move(output), scan_, runtime_filters_, ordering_, table_, key_grouped_partitioning_);
}
SparkPlan::BatchRDDPtr BatchScanExec::do_execute() const {
    auto result = rdd_backend()->data_source(std::dynamic_pointer_cast<const BatchScanExec>(self()));
    if (!result) throw std::logic_error("Scan RDD backend returned null");
    return result;
}
SparkPlan::BatchRDDPtr BatchScanExec::do_execute_columnar() const {
    throw c::UnsupportedScanPath("BatchScan requires the distributed native Task input backend");
}
} // namespace cspark::execution::datasources::v2
