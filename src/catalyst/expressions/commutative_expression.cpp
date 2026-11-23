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
#include "cspark/catalyst/expressions/commutative_expression.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include <deque>

namespace cspark::catalyst {
Expression::Children CommutativeExpression::gather_commutative(const Expression::Ptr &expression,const Collector &collect) {
    Expression::Children result;
    std::deque<Expression::Ptr> queue{expression};
    while (!queue.empty()) {
        auto current=std::move(queue.front()); queue.pop_front();
        auto operands=dynamic_cast<const CommutativeExpression *>(current.get()) ? collect(*current) : std::nullopt;
        if (operands) queue.insert(queue.end(),operands->begin(),operands->end());
        else result.push_back(current->canonicalized());
    }
    return result;
}
Expression::Children CommutativeExpression::order_commutative(const Expression &root, const Collector &collect) {
    auto operands = gather_commutative(root.shared_from_this(), collect);
    std::stable_sort(operands.begin(), operands.end(), [](const auto &l, const auto &r) { return l->hash_code() < r->hash_code(); });
    return operands;
}
Expression::Ptr CommutativeExpression::build_canonicalized_plan(const Expression &root,const Collector &collect,
    const Builder &build,CommutativeOptions options,std::optional<EvalMode> mode) {
    auto operands = order_commutative(root, collect);
    if (static_cast<int64_t>(operands.size())<options.multi_commutative_op_threshold) {
        auto result=operands.at(0);
        for (size_t i=1;i<operands.size();++i) result=build(std::move(result),operands[i]);
        return result;
    }
    // Scala can retain originalRoot through GC. C++ uses a fresh same-fields
    // copy so root -> canonical cache -> Multi -> root never forms a cycle.
    return std::make_shared<MultiCommutativeOp>(std::move(operands),typeid(root),mode,root.make_copy(root.children()));
}
MultiCommutativeOp::MultiCommutativeOp(Children operands,std::type_index op_class,std::optional<EvalMode> mode,Ptr root)
    : operands_(std::move(operands)),op_class_(op_class),eval_mode_(mode),original_root_(std::move(root)) {
    if (!original_root_) throw std::invalid_argument("null MultiCommutativeOp original root");
    for (const auto &operand : operands_) if (!operand) throw std::invalid_argument("null MultiCommutativeOp operand");
}
bool MultiCommutativeOp::nullable() const { return std::any_of(operands_.begin(),operands_.end(),[](const auto &e) { return e->nullable(); }); }
duckdb::LogicalType MultiCommutativeOp::data_type() const {
    // Native arithmetic currently admits only a proven commutative pair;
    // arbitrary Decimal reduction and reassociation require engine proof.
    if (dynamic_cast<const And *>(original_root_.get()) || dynamic_cast<const Or *>(original_root_.get())) return original_root_->data_type();
    if (const auto *arithmetic = dynamic_cast<const BinaryArithmetic *>(original_root_.get())) {
        if (!arithmetic->can_commute() || operands_.size() != 2)
            throw std::logic_error("native arithmetic reassociation is not proven");
        const auto inputs = arithmetic->function()->input_types();
        for (size_t i = 0; i < operands_.size(); ++i)
            if (!(AnnotatedType{operands_[i]->data_type(), operands_[i]->type_annotations()} == inputs[i]))
                throw std::logic_error("native arithmetic canonical operand type changed");
        return arithmetic->data_type();
    }
    throw std::logic_error("MultiCommutativeOp result type for this root is not ported");
}
bool MultiCommutativeOp::same_parameters(const Expression &other) const {
    const auto &m=static_cast<const MultiCommutativeOp &>(other);
    if (op_class_ != m.op_class_ || eval_mode_ != m.eval_mode_) return false;
    const auto *a = dynamic_cast<const BinaryArithmetic *>(original_root_.get());
    const auto *b = dynamic_cast<const BinaryArithmetic *>(m.original_root_.get());
    if (bool(a) != bool(b)) return false;
    return !a || (a->binding_matches_input() && b->binding_matches_input() && a->function()->equals(*b->function()));
}
size_t MultiCommutativeOp::parameter_hash() const {
    size_t hash = op_class_.hash_code() ^ (eval_mode_ ? static_cast<size_t>(*eval_mode_) + 1 : 0);
    if (const auto *arithmetic = dynamic_cast<const BinaryArithmetic *>(original_root_.get()))
        if (arithmetic->function()) hash ^= arithmetic->function()->hash_code();
    return hash;
}
Expression::Ptr MultiCommutativeOp::copy_with_children(Children children) const { return std::make_shared<MultiCommutativeOp>(std::move(children),op_class_,eval_mode_,original_root_); }
std::string MultiCommutativeOp::arg_string(size_t) const { return original_root_->node_name()+", "+std::to_string(operands_.size())+" operands"; }
std::string MultiCommutativeOp::code_arguments() const { return arg_string(0); }
AnyTreeNode::JsonFields MultiCommutativeOp::json_fields() const {
    std::string operands="[";
    for (size_t i=0;i<operands_.size();++i) { if(i)operands+=','; operands+=operands_[i]->to_json(); }
    return {{"operands",operands+']'},{"opClass",quote_json(original_root_->node_name())},{"evalMode",eval_mode_?quote_json(*eval_mode_==EvalMode::Legacy?"LEGACY":*eval_mode_==EvalMode::Ansi?"ANSI":"TRY"):"null"}};
}
} // namespace cspark::catalyst
