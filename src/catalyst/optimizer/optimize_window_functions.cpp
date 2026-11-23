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
// Fixed Spark 4.0.1 OptimizeWindowFunctions; native First identity is certified by its owner.
#include "cspark/catalyst/optimizer/optimize_window_functions.hpp"
namespace cspark::catalyst {
OptimizeWindowFunctions::OptimizeWindowFunctions(std::shared_ptr<const OptimizeWindowFunctionsBackend> backend)
    :Rule("org.apache.spark.sql.catalyst.optimizer.OptimizeWindowFunctions"),backend_(std::move(backend)) {
    if(!backend_)throw std::invalid_argument("OptimizeWindowFunctions requires native window backend");
}
LogicalPlan::Ptr OptimizeWindowFunctions::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null OptimizeWindowFunctions plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION);},rule_id(),
        [&](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
        const auto *window=dynamic_cast<const WindowExpression *>(expression.get());if(!window)return {};
        const auto *aggregate=dynamic_cast<const AggregateExpression *>(window->window_function().get());if(!aggregate)return {};
        const auto spec=window->window_spec();const auto *frame=dynamic_cast<const SpecifiedWindowFrame *>(spec->frame_specification().get());
        if(spec->order_spec().empty() || !frame || !(frame->frame_type()==RowFrame) || !dynamic_cast<const UnboundedPreceding *>(frame->lower().get()) ||
            (!dynamic_cast<const UnboundedFollowing *>(frame->upper().get())&&!dynamic_cast<const CurrentRow *>(frame->upper().get())))return {};
        const auto ignore_nulls=backend_->first_ignore_nulls(*aggregate->aggregate_function());if(!ignore_nulls)return {};
        const auto &children=aggregate->aggregate_function()->children();if(children.size()!=1)throw std::logic_error("qualified First must have one input");
        auto nth=backend_->bind_nth_value(std::make_shared<NthValue>(children[0],std::make_shared<Literal>(duckdb::Value::INTEGER(1)),*ignore_nulls));
        if(!nth || !nth->resolved() || nth->ignore_nulls()!=*ignore_nulls || !nth->input()->fast_equals(*children[0]) || IntegerLiteral::unapply(*nth->offset())!=1)
            throw std::logic_error("native NthValue binding changed the source rewrite");
        return std::make_shared<WindowExpression>(std::move(nth),spec);
    });
}
} // namespace cspark::catalyst
