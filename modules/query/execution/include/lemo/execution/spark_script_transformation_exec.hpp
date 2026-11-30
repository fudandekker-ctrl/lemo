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

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/base_script_transformation_exec.hpp"
namespace lemo::execution {
class SparkScriptTransformationExec final : public BaseScriptTransformationExec {
    using StoredOutput = catalyst::FieldCodec<Attributes>::Stored;
    using Fields = catalyst::PlanningFields<std::string, StoredOutput, catalyst::QualifiedNative<ScriptTransformationIOSchema>>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<SparkScriptTransformationExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, Attributes, Ptr, ScriptTransformationIOSchema);
public:
    SparkScriptTransformationExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseScriptTransformationExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    const std::string &script() const override { return fields_.get<0>(); }
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>());
    }
    const ScriptTransformationIOSchema &ioschema() const override { return fields_.get<2>().get(); }
    RowIterator process_iterator(RowIterator, Configuration) const override;
    std::string node_name() const override { return "SparkScriptTransformation"; }
    std::string arg_string(int32_t) const override { return quote_json(script()) + ", output=" + std::to_string(output().size()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"script", quote_json(script())}, {"outputCount", std::to_string(output().size())}}; }
    void Trace(cppgc::Visitor *visitor) const override { BaseScriptTransformationExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    Fields fields_;
};
} // namespace lemo::execution
