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

// Spark 4.0.1 WholeStageCodegenExec.scala InputAdapter, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/input_rdd_codegen.hpp"

namespace lemo::execution {
// A unary plan even though it is a leaf of the generated-code subtree. Only
// rendering is transparent; do not remove its actual child/tree identity.
class InputAdapter final : public InputRDDCodegenNode<UnaryExecNode> {
    using Shape = InputRDDCodegenNode<UnaryExecNode>;
    struct GCArgs { GCBase base; };
    friend struct catalyst::NodeFactory<InputAdapter>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {UnaryExecNode::prepare_base(access, std::move(child))};
    }
public:
    InputAdapter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)) {}
    using Shape::generate_tree_string;
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    std::optional<std::vector<std::string>> vector_types() const override { return child()->vector_types(); }
    bool supports_columnar() const override { return child()->supports_columnar(); }
    std::string node_name() const override { return "InputAdapter"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", "0"}}; }
    // Source public overrides: row/columnar use the child's public execution,
    // while broadcast deliberately calls the child's raw protected hook.
    PlanningRDD::Ptr do_execute() const override { return child()->execute(); }
    PlanningRDD::Ptr do_execute_columnar() const override { return child()->execute_columnar(); }
    std::any do_execute_broadcast() const override;
    template<class T> std::shared_ptr<broadcast::Broadcast<T>> do_execute_broadcast() const {
        return std::any_cast<std::shared_ptr<broadcast::Broadcast<T>>>(do_execute_broadcast());
    }
    PlanningRDD::Ptr input_rdd() const override { return child()->execute(); }
    PlanningBorrow<const InputAdapter> copy(std::optional<SparkPlan::Ptr> replacement = std::nullopt) const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<InputAdapter>::make(access, replacement ? *replacement : child());
    }
    bool need_copy_result() const override { return false; }
    void generate_tree_string(int32_t depth, LastChildren last_children, TreeStringAppend append,
                               bool verbose, std::string prefix, bool add_suffix,
                               int32_t max_fields, bool print_node_id, int32_t indent = 0) const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    bool can_check_limit_not_reached() const override { return true; }
    bool create_unsafe_projection() const override { return false; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("InputAdapter requires one child");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<InputAdapter>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("InputAdapter has no expression fields");
        return copy();
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
} // namespace lemo::execution
