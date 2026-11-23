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
#include "cspark/catalyst/plans/logical/local_relation.hpp"
namespace cspark::catalyst {
// Spark's completed transpose result: no input plans or computation remain here.
// Data uses the same immutable native collection contract as LocalRelation.
class Transpose final : public LeafNode {
public:
    explicit Transpose(Attributes output, std::shared_ptr<const LocalRelationData> data = {});
    Attributes output() const override { return output_; }
    const std::shared_ptr<const LocalRelationData> &data() const { return data_; }
    std::string node_name() const override { return "Transpose"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(output_.size()); }
    JsonFields json_fields() const override { return {{"nativeRows",std::to_string(data_ ? data_->row_count() : 0)}}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(),output_.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::TRANSPOSE}; }
private:
    const Attributes output_;
    const std::shared_ptr<const LocalRelationData> data_;
};
} // namespace cspark::catalyst
