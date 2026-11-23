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
#include "cspark/catalyst/plans/logical/transpose.hpp"
namespace cspark::catalyst {
Transpose::Transpose(Attributes output, std::shared_ptr<const LocalRelationData> data)
    : output_(std::move(output)), data_(std::move(data)) {
    for (const auto &a : output_) if (!a) throw std::invalid_argument("null Transpose output attribute");
}
LogicalPlan::Ptr Transpose::copy_with_expressions(Expressions expressions) const {
    Attributes output;
    for (const auto &e : expressions) {
        auto a = std::dynamic_pointer_cast<const Attribute>(e);
        if (!a) throw std::invalid_argument("Transpose output requires Attribute");
        output.push_back(std::move(a));
    }
    return std::make_shared<Transpose>(std::move(output),data_);
}
LogicalPlan::Ptr Transpose::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("Transpose has no children");
    return std::make_shared<Transpose>(output_,data_);
}
bool Transpose::same_parameters(const LogicalPlan &p) const {
    const auto &o = static_cast<const Transpose &>(p);
    const uint64_t rows = data_ ? data_->row_count() : 0;
    if (rows != (o.data_ ? o.data_->row_count() : 0) || output_.size() != o.output_.size()) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*o.output_[i])) return false;
    return rows == 0 || data_ == o.data_ || data_->equals(*o.data_);
}
size_t Transpose::parameter_hash() const {
    size_t h = std::hash<uint64_t>{}(data_ ? data_->row_count() : 0);
    for (const auto &a : output_) h ^= a->hash_code() + (h << 6) + (h >> 2);
    return h;
}
std::string Transpose::arg_string(size_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < output_.size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += output_[i]->simple_string(max_fields);
    }
    if (output_.size() > max_fields) result += "...";
    return result + "], nativeRows=" + std::to_string(data_ ? data_->row_count() : 0);
}
} // namespace cspark::catalyst
