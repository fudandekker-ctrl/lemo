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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
#include <unordered_map>

namespace cspark::catalyst {
class ExpressionEquals {
public:
    explicit ExpressionEquals(Expression::Ptr expression) : expression_(std::move(expression)) {}
    Expression::Ptr expression() const { return expression_; }
    size_t height() const { return expression_->height(); }
    bool operator==(const ExpressionEquals &other) const {
        return height() == other.height() && expression_->semantic_equals(*other.expression_);
    }
private:
    Expression::Ptr expression_;
};
struct ExpressionEqualsHash {
    size_t operator()(const ExpressionEquals &key) const {
        return (31U + key.expression()->semantic_hash()) * 31U + key.height();
    }
};
class EquivalentExpressions;
class ExpressionStats final : public execution::PlanningHeapObject {
    using Fields = PlanningFields<cppgc::Member<const Expression>, int32_t>;
    struct GCArgs { Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ExpressionStats>;
    friend class EquivalentExpressions;
    static Prepared prepare(PlanningOwnerAccess &access, Expression::Ptr expression, int32_t count) {
        if (!expression) throw std::invalid_argument("null equivalent expression statistic");
        return {{Fields(std::make_tuple(access.member(expression), count))}};
    }
    int32_t add_count(int32_t) const;
public:
    ExpressionStats(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    Expression::Ptr expression() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    int32_t use_count() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); }
private:
    mutable Fields fields_;
};
struct EquivalentExpressionMemberHash {
    size_t operator()(const cppgc::Member<const Expression> &) const;
};
struct EquivalentExpressionMemberEqual {
    bool operator()(const cppgc::Member<const Expression> &, const cppgc::Member<const Expression> &) const;
};
// Exact stateless semantic hash/equality policies; neither owns captures.
template<> struct PlanningNativePolicy<EquivalentExpressionMemberHash> : std::true_type {};
template<> struct PlanningNativePolicy<EquivalentExpressionMemberEqual> : std::true_type {};
// Callbacks adapt Spark's ambient TaskContext and JVM CodegenFallback trait.
// They inspect planning identity only; no computation/code generation lives here.
struct EquivalentExpressionsOptions {
    bool skip_for_shortcut = false;
    PlanningClosure<bool()> in_running_task;
    PlanningClosure<bool(const Expression::Ptr &)> is_codegen_fallback;
};
class EquivalentExpressions final : public execution::PlanningHeapObject {
    using Running = FieldCodec<PlanningClosure<bool()>>::Stored;
    using Fallback = FieldCodec<PlanningClosure<bool(const Expression::Ptr &)>>::Stored;
    using Map = std::unordered_map<cppgc::Member<const Expression>, cppgc::Member<const ExpressionStats>,
        EquivalentExpressionMemberHash, EquivalentExpressionMemberEqual>;
    using Fields = PlanningFields<bool, Running, Fallback, Map>;
    struct GCArgs { Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<EquivalentExpressions>;
    static Prepared prepare(PlanningOwnerAccess &access, EquivalentExpressionsOptions options = {}) {
        auto running = FieldCodec<PlanningClosure<bool()>>::store(access, options.in_running_task);
        auto fallback = FieldCodec<PlanningClosure<bool(const Expression::Ptr &)>>::store(access, options.is_codegen_fallback);
        return {{Fields(std::make_tuple(options.skip_for_shortcut, std::move(running), std::move(fallback), Map{}))}};
    }
public:
    EquivalentExpressions(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); }
    bool add_expr(const Expression::Ptr &) const;
    void add_expr_tree(const Expression::Ptr &) const;
    PlanningBorrow<const ExpressionStats> get_expr_state(const Expression::Ptr &) const;
    std::vector<PlanningBorrow<const ExpressionStats>> get_all_expr_states(int32_t count = 0) const;
    Expression::Children get_common_subexpressions() const;
    std::string debug_string(bool all = false) const;
private:
    bool supported_expression(const Expression::Ptr &) const;
    bool update_expr_in_map(const Expression::Ptr &, Map &, int32_t use_count = 1) const;
    void update_expr_tree(const Expression::Ptr &, Map &, int32_t use_count = 1) const;
    void update_common_exprs(const Expression::Children &, Map &, int32_t) const;
    Expression::Ptr skip_for_shortcut(const Expression::Ptr &) const;
    bool skip_shortcut() const { return fields_.get<0>(); }
    PlanningClosure<bool()> in_running_task() const { auto access = execution::CurrentAccess::get(); return FieldRead<Running>::read(access, fields_.get<1>()); }
    PlanningClosure<bool(const Expression::Ptr &)> is_codegen_fallback() const { auto access = execution::CurrentAccess::get(); return FieldRead<Fallback>::read(access, fields_.get<2>()); }
    mutable Fields fields_;
};
} // namespace cspark::catalyst
