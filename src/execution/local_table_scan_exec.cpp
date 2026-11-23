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
#include "cspark/execution/local_table_scan_exec.hpp"
namespace cspark::execution {
LocalTableScanExec::LocalTableScanExec(Attributes output, std::shared_ptr<const catalyst::LocalRelationData> rows,
                                     std::shared_ptr<catalyst::SparkDataStream> stream)
    : output_(std::move(output)), rows_(std::move(rows)), stream_(std::move(stream)) {
    // Reuse the established resolved/native schema qualification at this owned
    // collection boundary. This neither evaluates rows nor chooses partitions.
    (void)catalyst::LocalRelation(output_, rows_);
}
std::string LocalTableScanExec::arg_string(size_t fields) const {
    std::string result = row_count() == 0 ? "<empty>, [" : "[";
    for (size_t i = 0; i < output_.size() && i < fields; ++i) {
        if (i) result += ',';
        result += output_[i]->simple_string(fields);
    }
    return result + ']';
}
SparkPlan::Ptr LocalTableScanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LocalTableScan has no children");
    return std::make_shared<LocalTableScanExec>(output_, rows_, stream_);
}
SparkPlan::Ptr LocalTableScanExec::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    if (expressions.size() != output_.size()) throw std::invalid_argument("LocalTableScan output expression arity");
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const catalyst::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("LocalTableScan requires Attributes");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<LocalTableScanExec>(output, rows_, stream_);
}
bool LocalTableScanExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const LocalTableScanExec &>(plan);
    if (stream_ != other.stream_ || output_.size() != other.output_.size() || row_count() != other.row_count()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return row_count() == 0 || rows_ == other.rows_ || rows_->equals(*other.rows_);
}
size_t LocalTableScanExec::parameter_hash() const {
    size_t hash = row_count() ^ std::hash<const catalyst::SparkDataStream *>{}(stream_.get());
    for (const auto &attribute : output_) hash = hash * 31 + attribute->hash_code();
    return hash;
}
SparkPlan::Ptr LocalTableScanExec::do_canonicalize() const {
    const auto normalized = std::dynamic_pointer_cast<const LocalTableScanExec>(SparkPlan::do_canonicalize());
    if (!normalized) throw std::logic_error("LocalTableScan canonicalization lost its node type");
    return std::make_shared<LocalTableScanExec>(normalized->output_, normalized->rows_);
}
SparkPlan::BatchRDDPtr LocalTableScanExec::do_execute() const {
    throw std::logic_error("LocalTableScan requires distributed native collection partitioning and RDD execution");
}
} // namespace cspark::execution
