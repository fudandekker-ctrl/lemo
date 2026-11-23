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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
// Source metadata only: no row codec, process launch or script executor.
struct ScriptInputOutputSchema {
    using Properties = std::vector<std::pair<std::string, std::string>>;
    Properties input_row_format, output_row_format;
    std::optional<std::string> input_serde_class, output_serde_class;
    Properties input_serde_props, output_serde_props;
    std::optional<std::string> record_reader_class, record_writer_class;
    bool schema_less = false;
    bool operator==(const ScriptInputOutputSchema &) const;
    size_t hash_code() const;
    std::string to_json() const;
};
class ScriptTransformation final : public ReferenceAllColumns<UnaryNode> {
public:
    ScriptTransformation(std::string script, Attributes output, Ptr child, ScriptInputOutputSchema ioschema);
    const std::string &script() const { return script_; }
    const ScriptInputOutputSchema &ioschema() const { return ioschema_; }
    Attributes output() const override { return output_; }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_script_transform(*this); }
    std::string node_name() const override { return "ScriptTransformation"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return Expressions(output_.begin(), output_.end()); }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::string script_;
    const Attributes output_;
    const ScriptInputOutputSchema ioschema_;
};
} // namespace cspark::catalyst
