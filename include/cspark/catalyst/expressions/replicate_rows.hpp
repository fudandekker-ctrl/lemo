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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"

namespace cspark::catalyst {
// Optimizer-only generator description. DuckDB owns actual row replication.
class ReplicateRows final : public Generator {
public:
    explicit ReplicateRows(Children children);
    const Children &children() const override { return children_; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType element_schema() const override;
    TypeAnnotationsPtr element_schema_annotations() const override;
    std::string node_name() const override { return "ReplicateRows"; }
    std::string arg_string(size_t max_fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<ReplicateRows>(std::move(children)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    const Children children_;
};
} // namespace cspark::catalyst
