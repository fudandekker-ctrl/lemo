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
#include "lemo/spark_task/full_outer_join.hpp"
#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
namespace lemo {
namespace {
namespace e=execution;namespace j=e::joins;namespace c=catalyst;namespace d=duckdb;
void require(bool value,const char *message){if(!value)throw std::invalid_argument(message);}
}
e::SparkPlan::Ptr NativeSparkPlanRDDBackend::full_outer_broadcast_plan(e::PlanningBorrow<const j::BroadcastNestedLoopJoinExec> join) const {
    auto a=c::CurrentAccess::get();
    require(join && a.cast<const c::FullOuter>(join->join_type()) && e::exchange::ValidateRequirements::validate_node(*join),
        "Full BNLJ requires its actual prepared broadcast/stream roles");
    const bool build_left=join->build_side()==c::BuildLeft;
    const auto build=join->children()[build_left?0:1];
    const auto exchange=a.cast<const e::exchange::BroadcastExchangeExec>(build);
    if (!exchange || !a.cast<const c::IdentityBroadcastMode>(exchange->mode()))
        throw std::invalid_argument("Full BNLJ requires its identity broadcast build; actual build: " + build->node_name());
    auto session=services()->open_compile_session();require(bool(session),"Full BNLJ qualification session unavailable");
    auto &connection=session->connection();
    auto attributes=join->left()->output();const auto right=join->right()->output();attributes.insert(attributes.end(),right.begin(),right.end());
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
    if(join->condition()) {
        const auto predicate=compiler.compile(completed_native_subqueries(*join->condition()));
        // Spark's match/output branches evaluate ON separately. Reuse the
        // existing native Full decomposition domain, not a new effect policy.
        require(!predicate->CanThrow() && !predicate->IsVolatile() && predicate->IsConsistent() && !predicate->HasSubquery(),
            "Full BNLJ requires a consistent nonthrowing nonvolatile predicate without subqueries");
    }
    const auto stream=join->children()[build_left?1:0];
    const auto identity=c::NodeFactory<c::AttributeReference>::make(a,"__bnlj_build_row",d::LogicalType::BIGINT,false);
    auto numbered_output=exchange->child()->output();numbered_output.push_back(identity);
    const auto gathered=c::NodeFactory<e::exchange::ShuffleExchangeExec>::make(a,c::SinglePartition::instance(),exchange->child());
    const auto numbered=c::NodeFactory<j::FullOuterStageExec>::make(a,j::FullOuterStage::NumberBuild,numbered_output,gathered);
    const auto broadcast=c::NodeFactory<e::exchange::BroadcastExchangeExec>::make(a,c::IdentityBroadcastMode::instance(),numbered);
    const auto local_join=[&]() -> e::PlanningBorrow<const j::BroadcastNestedLoopJoinExec> {
        const auto type=build_left?c::JoinType::Ptr(c::NodeFactory<c::RightOuter>::make(a)):
            c::JoinType::Ptr(c::NodeFactory<c::LeftOuter>::make(a));
        return c::NodeFactory<j::BroadcastNestedLoopJoinExec>::make(a,build_left?e::SparkPlan::Ptr(broadcast):stream,
            build_left?stream:e::SparkPlan::Ptr(broadcast),join->build_side(),type,join->condition());
    };
    const auto business_join=local_join();
    e::ProjectExec::NamedList business_fields;
    for(auto attribute:join->output())business_fields.push_back(attribute);
    const auto business=c::NodeFactory<e::ProjectExec>::make(a,std::move(business_fields),business_join);
    const auto marker_join=local_join();
    c::AttributePtr nullable_identity;
    for(auto attribute:marker_join->output())if(attribute->expr_id()==identity->expr_id())nullable_identity=attribute;
    require(bool(nullable_identity),"Full BNLJ marker lost the numbered build occurrence");
    const auto marker=c::NodeFactory<c::Alias>::make(a,nullable_identity,"__bnlj_matched_row");
    const auto markers=c::NodeFactory<e::ProjectExec>::make(a,e::ProjectExec::NamedList{marker},marker_join);
    const auto all_markers=c::NodeFactory<e::exchange::ShuffleExchangeExec>::make(a,c::SinglePartition::instance(),markers);
    const auto matched=c::NodeFactory<j::FullOuterStageExec>::make(a,j::FullOuterStage::MatchedBuildIds,
        e::SparkPlan::Attributes{marker->to_attribute()->with_nullability(false)},all_markers);
    const auto matched_broadcast=c::NodeFactory<e::exchange::BroadcastExchangeExec>::make(a,c::IdentityBroadcastMode::instance(),matched);
    const auto match_key=compiler.bind_equality(c::NodeFactory<c::EqualTo>::make(a,identity,matched->output()[0]));
    const auto tail=c::NodeFactory<j::BroadcastNestedLoopJoinExec>::make(a,numbered,matched_broadcast,c::BuildRight,
        c::NodeFactory<c::LeftAnti>::make(a),std::optional<c::Expression::Ptr>{match_key});
    e::ProjectExec::NamedList tail_fields;
    const auto stream_output=stream->output();
    for(auto attribute:join->output()) {
        const auto position=c::AttributeSeq(stream_output).index_of(attribute->expr_id());
        if(position<0)tail_fields.push_back(attribute);
        else {
            const auto null_value=c::NodeFactory<c::Literal>::make(a,d::Value(attribute->data_type()),attribute->type_annotations());
            tail_fields.push_back(c::NodeFactory<c::Alias>::make(a,null_value,attribute->name(),attribute->expr_id(),
                attribute->qualifier(),std::optional<c::Metadata>{attribute->metadata()}));
        }
    }
    const auto unmatched=c::NodeFactory<e::ProjectExec>::make(a,std::move(tail_fields),tail);
    const auto result=c::NodeFactory<e::UnionExec>::make(a,e::SparkPlan::Children{business,unmatched});
    require(result->output().size()==join->output().size(),"Full BNLJ changed its public width");
    const auto output=result->output(),expected=join->output();
    for(size_t i=0;i<output.size();++i)require(output[i]->fast_equals(*expected[i]),"Full BNLJ changed output identity, type or nullability");
    return result;
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::full_outer_stage(e::PlanningBorrow<const j::FullOuterStageExec> node,BatchRDDPtr input) const {
    return narrow(node,input);
}
d::unique_ptr<d::LogicalOperator> compile_native_full_outer_stage(d::Connection &connection,
        const j::FullOuterStageExec &stage,d::unique_ptr<d::LogicalOperator> input,d::TableIndex index,d::TableIndex aggregate_index) {
    require(bool(input) && index!=aggregate_index,"Full BNLJ stage requires distinct native indexes and actual input");
    input->ResolveOperatorTypes();const auto attributes=stage.child()->output();const auto bindings=input->GetColumnBindings();
    require(attributes.size()==input->types.size(),"Full BNLJ stage input width changed");
    for(size_t i=0;i<attributes.size();++i)require(attributes[i]->data_type().EqualsIncludingCollation(input->types[i]),"Full BNLJ stage input type changed");
    if(stage.phase()==j::FullOuterStage::NumberBuild) {
        auto result=d::make_uniq<d::LogicalWindow>(index);result->expressions.push_back(native_full_join_row_number(connection));
        result->children.push_back(std::move(input));result->ResolveOperatorTypes();return result;
    }
    require(input->types==d::vector<d::LogicalType>{d::LogicalType::BIGINT},"Full BNLJ match input must be its single BIGINT identity");
    auto value=d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[0]);
    auto predicate=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL,d::LogicalType::BOOLEAN);
    predicate->GetChildrenMutable().push_back(value->Copy());
    auto filter=d::make_uniq<d::LogicalFilter>(std::move(predicate));filter->children.push_back(std::move(input));
    auto result=d::make_uniq<d::LogicalAggregate>(index,aggregate_index,d::vector<d::unique_ptr<d::Expression>>{});
    result->groups.push_back(std::move(value));result->grouping_sets.push_back({duckdb::ProjectionIndex(0)});result->children.push_back(std::move(filter));
    result->ResolveOperatorTypes();return result;
}
}
