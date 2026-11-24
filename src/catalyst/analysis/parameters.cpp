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
#include "cspark/catalyst/analysis/parameters.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/map_sort.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include <set>
namespace cspark::catalyst {
namespace {
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Binder = std::function<std::optional<Expr>(const Expr &)>;
bool not_allowed(const Expr &expression) {
    return expression->exists([](const Expr &e) {
        if (dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const CreateNamedStruct *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
            dynamic_cast<const CreateMap *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const MapFromArrays *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return false;
        if (const auto *a=dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return not_allowed(a->child());
        return true;
    });
}
void check_arg(const std::string &name,const Expr &e) {
    if (not_allowed(e)) throw AnalysisException("INVALID_SQL_ARG","42K08",{{"name",name}},e->origin(),"Invalid SQL argument: "+name);
}
Plan bind_parameters(const Plan &plan,const Binder &binder) {
    bool stop=false;
    return plan->resolve_operators_down_with_pruning([&](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PARAMETER)&&!stop;
    },unknown_rule_id,[&](const Plan &node)->std::optional<Plan> {
        stop=dynamic_cast<const ParameterizedQuery *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())!=nullptr;
        return node->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::PARAMETER);
        },unknown_rule_id,[&](const Expr &e)->std::optional<Expr> {
            if (auto result=binder(e)) return result;
            if (const auto sub=CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e))
                return sub->with_new_plan(bind_parameters(sub->plan(),binder));
            return {};
        });
    });
}
bool resolved(const LogicalPlan::Expressions &args) { return std::all_of(args.begin(),args.end(),[](const Expr &e){return e->resolved();}); }
}
LogicalPlan::Ptr MoveParameterizedQueriesDown::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null parameter movement plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::PARAMETERIZED_QUERY);},unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        const auto pq=CurrentAccess::get().cast<const ParameterizedQuery>(node);
        if (!pq || !pq->exists([](const Ptr &p){return p->tree_pattern_bits().contains_pattern(TreePattern::COMMAND)&&dynamic_cast<const SupervisingCommand *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());})) return {};
        std::function<Ptr(const Ptr &)> transform;
        transform=[&](const Ptr &p)->Ptr {
            if (const auto *command=dynamic_cast<const SupervisingCommand *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return command->with_transformed_supervised_plan(transform);
            return pq->with_new_children({p});
        };
        return pq->child()->resolve_operators_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::COMMAND);},unknown_rule_id,[&](const Ptr &p)->std::optional<Ptr> {
            if (dynamic_cast<const SupervisingCommand *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return transform(p);
            return {};
        });
    });
}
LogicalPlan::Ptr BindParameters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null parameter binding plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::PARAMETERIZED_QUERY);},unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        if (const auto *pq=dynamic_cast<const NameParameterizedQuery *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); pq &&
            !pq->child()->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH)&&resolved(pq->arg_values())) {
            const auto arg_values=pq->arg_values();
            if (pq->arg_names().size()!=arg_values.size()) throw CatalystInternalError("parameter argument name/value counts differ",node->origin());
            std::unordered_map<std::string,Expr> args;
            for (size_t i=0;i<pq->arg_names().size();++i) args.insert_or_assign(pq->arg_names()[i],arg_values[i]);
            for (const auto &entry:args) check_arg(entry.first,entry.second);
            return bind_parameters(pq->child(),[&](const Expr &e)->std::optional<Expr> {
                if (const auto *p=dynamic_cast<const NamedParameter *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) { const auto it=args.find(p->name());if (it!=args.end()) return it->second; }
                return {};
            });
        }
        if (const auto *pq=dynamic_cast<const PosParameterizedQuery *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); pq &&
            !pq->child()->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH)&&resolved(pq->args())) {
            const auto arg_values=pq->args();
            for (size_t i=0;i<arg_values.size();++i) check_arg("_"+std::to_string(i),arg_values[i]);
            std::set<int32_t> positions;
            bind_parameters(pq->child(),[&](const Expr &e)->std::optional<Expr> {if (const auto *p=dynamic_cast<const PosParameter *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {positions.insert(p->pos());return e;}return {};});
            std::unordered_map<int32_t,size_t> indexes;
            for (const auto pos:positions) indexes.emplace(pos,indexes.size());
            return bind_parameters(pq->child(),[&](const Expr &e)->std::optional<Expr> {
                if (const auto *p=dynamic_cast<const PosParameter *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {const auto it=indexes.find(p->pos());if (it!=indexes.end()&&it->second<arg_values.size()) return arg_values[it->second];}
                return {};
            });
        }
        return {};
    });
}
} // namespace cspark::catalyst
