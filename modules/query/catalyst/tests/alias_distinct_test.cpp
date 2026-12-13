#include "gtest_runner.hpp"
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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/optimizer/replace_distinct_with_aggregate.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;
using c::PlanningOwnerAccess;using c::CurrentAccess;
template<class T,class... Args>auto make_node(Args&&... args){auto access=CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const c::PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}

void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
class Source final:public c::LeafNode{
    using AttrsStored=typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::LogicalPlan>::PreparedChildren children;std::tuple<AttrsStored,AttrsStored,c::StatisticsStored>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs attrs,Attrs metadata={},c::Statistics stats=c::Statistics(100,10)){
        auto origin=capture_origin();auto children=prepare_children(access,{});
        return {std::move(origin),std::move(children),{c::FieldCodec<Attrs>::store(access,std::move(attrs)),c::FieldCodec<Attrs>::store(access,std::move(metadata)),c::FieldCodec<c::Statistics>::store(access,std::move(stats))}};
    }
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{auto access=CurrentAccess::get();return c::FieldRead<AttrsStored>::read(access,fields_.get<0>());}
    Attrs metadata_output()const override{auto access=CurrentAccess::get();return c::FieldRead<AttrsStored>::read(access,fields_.get<1>());}
    std::optional<int64_t>max_rows()const override{return 10;}std::optional<int64_t>max_rows_per_partition()const override{return 2;}
    c::SortOrder::Ordering output_ordering()const override{auto attrs=output();return attrs.empty()?c::SortOrder::Ordering{}:c::SortOrder::Ordering{make_node<c::SortOrder>(attrs[0],c::SortDirection::ascending())};}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return statistics_value();}
    std::string node_name()const override{return "AliasDistinctSourceFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return make_node<Source>(output(),metadata_output(),statistics_value());}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto&s=static_cast<const Source&>(p);const auto attrs=output(),other_attrs=s.output(),metadata=metadata_output(),other_metadata=s.metadata_output();if(attrs.size()!=other_attrs.size()||metadata.size()!=other_metadata.size()||!(statistics_value()==s.statistics_value()))return false;for(size_t i=0;i<attrs.size();++i)if(!attrs[i]->fast_equals(*other_attrs[i]))return false;for(size_t i=0;i<metadata.size();++i)if(!metadata[i]->fast_equals(*other_metadata[i]))return false;return true;}
    size_t parameter_hash()const override{return output().size();}
private:
    c::Statistics statistics_value()const{auto access=CurrentAccess::get();return c::FieldRead<c::StatisticsStored>::read(access,fields_.get<2>());}
    c::PlanningFields<AttrsStored,AttrsStored,c::StatisticsStored>fields_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
    struct GCArgs{std::tuple<>fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "AliasDistinctFixture";}
    std::vector<Batch>batches()const override{return {{"EliminateSubqueryAliases",once,{make_node<c::EliminateSubqueryAliases>()}},{"Replace Operators",fixed_point(100),{make_node<c::ReplaceDistinctWithAggregate>()}}};}
private:c::PlanningFields<>fields_;
};
void alias_contracts(){
    auto a=make_node<c::AttributeReference>("a",d::LogicalType::INTEGER,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{"old"});
    auto visible=make_node<c::AttributeReference>("visible",d::LogicalType::BIGINT,true,c::MetadataAttribute::metadata("visible"));
    auto hidden=c::MetadataColumnHelper(make_node<c::AttributeReference>("hidden",d::LogicalType::BIGINT,true,c::MetadataAttribute::metadata("hidden"))).mark_as_qualified_access_only();
    auto source=make_node<Source>(Attrs{a},Attrs{visible,hidden});
    auto alias=make_node<c::SubqueryAlias>(std::vector<std::string>{"cat","db","view"},source);
    auto output=alias->output();check(output[0]->expr_id()==a->expr_id()&&output[0]->qualifier()==std::vector<std::string>({"cat","db","view"})&&a->qualifier()==std::vector<std::string>({"old"}),"alias rewrites qualifier without changing identity or mutating child");
    auto metadata=alias->metadata_output();check(metadata.size()==1&&metadata[0]->expr_id()==visible->expr_id()&&metadata[0]->qualifier()==output[0]->qualifier(),"alias leaf metadata hides qualified-access-only columns and applies full qualifier");
    auto chain=make_node<c::SubqueryAlias>("outer",alias);check(chain->metadata_output().size()==1&&chain->metadata_output()[0]->qualifier()==std::vector<std::string>({"outer"}),"alias chain preserves visibility and replaces qualifiers");
    auto filter=make_node<c::Filter>(c::Literal::true_literal(),source);check(make_node<c::SubqueryAlias>("wrapped",filter)->metadata_output().empty(),"alias over arbitrary unary node does not propagate leaf metadata");
    check(alias->max_rows()==10&&alias->max_rows_per_partition()==10&&alias->output_ordering().size()==1&&alias->output_ordering()[0]->satisfies(*source->output_ordering()[0]),"alias preserves source total bound and ordering with source per-partition default");
    auto resolved=alias->resolve({"cat","db","view","a"},[](const std::string&l,const std::string&r){return l==r;});check(resolved&&resolved->expr_id()==a->expr_id(),"qualified attribute resolution consumes actual alias output");
    check(alias->canonicalized()->fast_equals(*source->canonicalized())&&alias->clone()->fast_equals(*alias)&&alias->has_own_pattern(c::TreePattern::SUBQUERY_ALIAS),"alias canonical stripping, cloning and intrinsic pattern");
    check(c::AliasIdentifier("a.b",{"db name","tick`name"}).to_string()=="`db name`.`tick``name`.`a.b`","AliasIdentifier uses per-part quoteIfNeeded with escaping");
    check(c::AliasIdentifier("normal",{"db"}).to_string()=="db.normal"&&c::SubqueryAlias::generate_subquery_name("_x")=="__auto_generated_subquery_name_x","identifier rendering and deterministic generated-name helper");
    rejects([&]{make_node<c::SubqueryAlias>(std::vector<std::string>{},source);},"nonempty multipart");
    auto rule=make_node<c::EliminateSubqueryAliases>();
    auto nested=make_node<c::Filter>(c::Literal::true_literal(),make_node<c::SubqueryAlias>("b",make_node<c::SubqueryAlias>("a",source)));
    auto eliminated=rule->apply(nested);check(eliminated->children()[0]==source&&rule->apply(eliminated)->fast_equals(*eliminated),"upstream top/mid/nested elimination and idempotence");
    auto projection=make_node<c::Project>(c::Project::ProjectList{output[0]},alias);auto stripped=rule->apply(projection);check(stripped->missing_input().empty()&&stripped->output()[0]->expr_id()==a->expr_id(),"elimination preserves already resolved reference identity despite qualifier changes");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&]{check(rule->apply(alias)==source,"source alias rule permits ordinary transform inside analyzer");rejects([&]{source->transform_up([](const Ptr&)->std::optional<Ptr>{return {};});},"transform method called in Analyzer");});
}
void distinct_contracts(){
    auto a=make_node<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make_node<c::AttributeReference>("b",d::LogicalType::VARCHAR);
    c::ColumnStat column;column.distinct_count=c::BigInt(7);c::Statistics rich(200,10,c::AttributeMap<c::ColumnStat>({{a,column}}),true);
    auto source=make_node<Source>(Attrs{a,b},Attrs{a},rich);auto distinct=make_node<c::Distinct>(source);
    check(distinct->resolved()&&distinct->same_output(*source)&&distinct->metadata_output()==source->metadata_output()&&distinct->max_rows()==10&&distinct->max_rows_per_partition()==10,"Distinct source output metadata and total/default bounds");
    check(distinct->output_ordering().empty()&&distinct->has_own_pattern(c::TreePattern::DISTINCT_LIKE),"Distinct does not invent preserved ordering");
    check(distinct->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a,b})},"Distinct establishes full-row uniqueness");
    auto empty=make_node<c::Distinct>(make_node<Source>(Attrs{}));check(empty->distinct_keys({})==c::DistinctKeys{c::ExpressionSet{}},"empty-schema Distinct retains meaningful empty key");
    check(distinct->stats({})==c::Statistics(200),"size-only Distinct drops row/column/runtime facts");
    auto zero=make_node<c::Distinct>(make_node<Source>(Attrs{a},Attrs{},c::Statistics(0,0)));check(zero->stats({})==c::Statistics(1),"size-only Distinct zero bytes follows unary fallback floor");
    check(make_node<c::Distinct>(source)->stats({true})==c::Statistics(200),"Distinct CBO uses Aggregate estimator and source size-only fallback when grouping column stats are missing");
    auto rule=make_node<c::ReplaceDistinctWithAggregate>();auto aggregate=planning_cast<const c::Aggregate>(rule->apply(distinct));
    check(aggregate&&aggregate->child()==source&&aggregate->grouping_expressions()==c::LogicalPlan::Expressions({a,b})&&aggregate->output()[0]->expr_id()==a->expr_id()&&aggregate->aggregate_expressions().size()==2,"upstream replacement preserves all output columns as grouping and projection");
    check(rule->apply(aggregate)->fast_equals(*aggregate)&&rule->apply(source)==source,"pattern-pruned replacement is idempotent and keeps unaffected identity");
    auto nested=make_node<c::Distinct>(distinct);auto rewritten=rule->apply(nested);check(!rewritten->exists([](const Ptr&p){return dynamic_cast<const c::Distinct*>(&*p)!=nullptr;}),"source top-down transform rewrites nested Distincts");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&]{rejects([&]{rule->apply(distinct);},"transform method called in Analyzer");});
    auto executor=make_node<Executor>();auto aliased=make_node<c::Distinct>(make_node<c::SubqueryAlias>("t",source));auto optimized=executor->execute(aliased);
    check(dynamic_cast<const c::Aggregate*>(&*optimized)&&optimized->children()[0]==source&&optimized->missing_input().empty(),"real Once/FixedPoint batches consume both source rules in order");
}
}

TEST(CatalystAliasDistinct, AliasContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { alias_contracts(); });
}

TEST(CatalystAliasDistinct, DistinctContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { distinct_contracts(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
