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
#include <unordered_map>

namespace cspark::catalyst {
class ExpressionEquals {
public:
    explicit ExpressionEquals(Expression::Ptr expression) : expression_(std::move(expression)) {}
    const Expression::Ptr &expression() const { return expression_; }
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
struct ExpressionStats {
    Expression::Ptr expr;
    int32_t use_count;
};
// Callbacks adapt Spark's ambient TaskContext and JVM CodegenFallback trait.
// They inspect planning identity only; no computation/code generation lives here.
struct EquivalentExpressionsOptions {
    bool skip_for_shortcut = false;
    std::function<bool()> in_running_task;
    std::function<bool(const Expression::Ptr &)> is_codegen_fallback;
};
class EquivalentExpressions {
public:
    explicit EquivalentExpressions(EquivalentExpressionsOptions options = {}) : options_(std::move(options)) {}
    bool add_expr(const Expression::Ptr &);
    void add_expr_tree(const Expression::Ptr &);
    std::shared_ptr<const ExpressionStats> get_expr_state(const Expression::Ptr &) const;
    std::vector<std::shared_ptr<const ExpressionStats>> get_all_expr_states(int32_t count = 0) const;
    Expression::Children get_common_subexpressions() const;
    std::string debug_string(bool all = false) const;
private:
    using Map = std::unordered_map<ExpressionEquals, std::shared_ptr<ExpressionStats>, ExpressionEqualsHash>;
    bool supported_expression(const Expression::Ptr &) const;
    bool update_expr_in_map(const Expression::Ptr &, Map &, int32_t use_count = 1);
    void update_expr_tree(const Expression::Ptr &, Map &, int32_t use_count = 1);
    void update_common_exprs(const Expression::Children &, Map &, int32_t);
    Expression::Ptr skip_for_shortcut(const Expression::Ptr &) const;
    EquivalentExpressionsOptions options_;
    Map equivalence_map_;
};
} // namespace cspark::catalyst
