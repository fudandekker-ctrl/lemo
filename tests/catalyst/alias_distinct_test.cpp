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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/optimizer/replace_distinct_with_aggregate.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
class Source final:public c::LeafNode{
public:
    Source(Attrs attrs,Attrs metadata={},c::Statistics stats=c::Statistics(100,10)):attrs_(std::move(attrs)),metadata_(std::move(metadata)),stats_(std::move(stats)){}
    Attrs output()const override{return attrs_;}Attrs metadata_output()const override{return metadata_;}
    std::optional<int64_t>max_rows()const override{return 10;}std::optional<int64_t>max_rows_per_partition()const override{return 2;}
    c::SortOrder::Ordering output_ordering()const override{return attrs_.empty()?c::SortOrder::Ordering{}:c::SortOrder::Ordering{std::make_shared<c::SortOrder>(attrs_[0],c::SortDirection::ascending())};}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return stats_;}
    std::string node_name()const override{return "AliasDistinctSourceFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(attrs_,metadata_,stats_);}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto&s=static_cast<const Source&>(p);if(attrs_.size()!=s.attrs_.size()||metadata_.size()!=s.metadata_.size()||!(stats_==s.stats_))return false;for(size_t i=0;i<attrs_.size();++i)if(!attrs_[i]->fast_equals(*s.attrs_[i]))return false;for(size_t i=0;i<metadata_.size();++i)if(!metadata_[i]->fast_equals(*s.metadata_[i]))return false;return true;}
    size_t parameter_hash()const override{return attrs_.size();}
private:const Attrs attrs_,metadata_;const c::Statistics stats_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
protected:
    std::string name()const override{return "AliasDistinctFixture";}
    std::vector<Batch>batches()const override{return {{"EliminateSubqueryAliases",once,{std::make_shared<c::EliminateSubqueryAliases>()}},{"Replace Operators",fixed_point(100),{std::make_shared<c::ReplaceDistinctWithAggregate>()}}};}
};
void alias_contracts(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{"old"});
    auto visible=std::make_shared<c::AttributeReference>("visible",d::LogicalType::BIGINT,true,c::MetadataAttribute::metadata("visible"));
    auto hidden=c::MetadataColumnHelper(std::make_shared<c::AttributeReference>("hidden",d::LogicalType::BIGINT,true,c::MetadataAttribute::metadata("hidden"))).mark_as_qualified_access_only();
    auto source=std::make_shared<Source>(Attrs{a},Attrs{visible,hidden});
    auto alias=std::make_shared<c::SubqueryAlias>(std::vector<std::string>{"cat","db","view"},source);
    auto output=alias->output();check(output[0]->expr_id()==a->expr_id()&&output[0]->qualifier()==std::vector<std::string>({"cat","db","view"})&&a->qualifier()==std::vector<std::string>({"old"}),"alias rewrites qualifier without changing identity or mutating child");
    auto metadata=alias->metadata_output();check(metadata.size()==1&&metadata[0]->expr_id()==visible->expr_id()&&metadata[0]->qualifier()==output[0]->qualifier(),"alias leaf metadata hides qualified-access-only columns and applies full qualifier");
    auto chain=std::make_shared<c::SubqueryAlias>("outer",alias);check(chain->metadata_output().size()==1&&chain->metadata_output()[0]->qualifier()==std::vector<std::string>({"outer"}),"alias chain preserves visibility and replaces qualifiers");
    auto filter=std::make_shared<c::Filter>(c::Literal::true_literal(),source);check(std::make_shared<c::SubqueryAlias>("wrapped",filter)->metadata_output().empty(),"alias over arbitrary unary node does not propagate leaf metadata");
    check(alias->max_rows()==10&&alias->max_rows_per_partition()==10&&alias->output_ordering().size()==1&&alias->output_ordering()[0]->satisfies(*source->output_ordering()[0]),"alias preserves source total bound and ordering with source per-partition default");
    auto resolved=alias->resolve({"cat","db","view","a"},[](const std::string&l,const std::string&r){return l==r;});check(resolved&&resolved->expr_id()==a->expr_id(),"qualified attribute resolution consumes actual alias output");
    check(alias->canonicalized()->fast_equals(*source->canonicalized())&&alias->clone()->fast_equals(*alias)&&alias->has_own_pattern(c::TreePattern::SUBQUERY_ALIAS),"alias canonical stripping, cloning and intrinsic pattern");
    check(c::AliasIdentifier("a.b",{"db name","tick`name"}).to_string()=="`db name`.`tick``name`.`a.b`","AliasIdentifier uses per-part quoteIfNeeded with escaping");
    check(c::AliasIdentifier("normal",{"db"}).to_string()=="db.normal"&&c::SubqueryAlias::generate_subquery_name("_x")=="__auto_generated_subquery_name_x","identifier rendering and deterministic generated-name helper");
    rejects([&]{std::make_shared<c::SubqueryAlias>(std::vector<std::string>{},source);},"nonempty multipart");
    c::EliminateSubqueryAliases rule;
    auto nested=std::make_shared<c::Filter>(c::Literal::true_literal(),std::make_shared<c::SubqueryAlias>("b",std::make_shared<c::SubqueryAlias>("a",source)));
    auto eliminated=rule.apply(nested);check(eliminated->children()[0]==source&&rule.apply(eliminated)->fast_equals(*eliminated),"upstream top/mid/nested elimination and idempotence");
    auto projection=std::make_shared<c::Project>(c::Project::ProjectList{output[0]},alias);auto stripped=rule.apply(projection);check(stripped->missing_input().empty()&&stripped->output()[0]->expr_id()==a->expr_id(),"elimination preserves already resolved reference identity despite qualifier changes");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&]{check(rule.apply(alias)==source,"source alias rule permits ordinary transform inside analyzer");rejects([&]{source->transform_up([](const Ptr&)->std::optional<Ptr>{return {};});},"transform method called in Analyzer");});
}
void distinct_contracts(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::VARCHAR);
    c::ColumnStat column;column.distinct_count=c::BigInt(7);c::Statistics rich(200,10,c::AttributeMap<c::ColumnStat>({{a,column}}),true);
    auto source=std::make_shared<Source>(Attrs{a,b},Attrs{a},rich);auto distinct=std::make_shared<c::Distinct>(source);
    check(distinct->resolved()&&distinct->same_output(*source)&&distinct->metadata_output()==source->metadata_output()&&distinct->max_rows()==10&&distinct->max_rows_per_partition()==10,"Distinct source output metadata and total/default bounds");
    check(distinct->output_ordering().empty()&&distinct->has_own_pattern(c::TreePattern::DISTINCT_LIKE),"Distinct does not invent preserved ordering");
    check(distinct->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a,b})},"Distinct establishes full-row uniqueness");
    auto empty=std::make_shared<c::Distinct>(std::make_shared<Source>(Attrs{}));check(empty->distinct_keys({})==c::DistinctKeys{c::ExpressionSet{}},"empty-schema Distinct retains meaningful empty key");
    check(distinct->stats({})==c::Statistics(200),"size-only Distinct drops row/column/runtime facts");
    auto zero=std::make_shared<c::Distinct>(std::make_shared<Source>(Attrs{a},Attrs{},c::Statistics(0,0)));check(zero->stats({})==c::Statistics(1),"size-only Distinct zero bytes follows unary fallback floor");
    check(std::make_shared<c::Distinct>(source)->stats({true})==c::Statistics(200),"Distinct CBO uses Aggregate estimator and source size-only fallback when grouping column stats are missing");
    c::ReplaceDistinctWithAggregate rule;auto aggregate=std::dynamic_pointer_cast<const c::Aggregate>(rule.apply(distinct));
    check(aggregate&&aggregate->child()==source&&aggregate->grouping_expressions()==c::LogicalPlan::Expressions({a,b})&&aggregate->output()[0]->expr_id()==a->expr_id()&&aggregate->aggregate_expressions().size()==2,"upstream replacement preserves all output columns as grouping and projection");
    check(rule.apply(aggregate)->fast_equals(*aggregate)&&rule.apply(source)==source,"pattern-pruned replacement is idempotent and keeps unaffected identity");
    auto nested=std::make_shared<c::Distinct>(distinct);auto rewritten=rule.apply(nested);check(!rewritten->exists([](const Ptr&p){return dynamic_cast<const c::Distinct*>(p.get())!=nullptr;}),"source top-down transform rewrites nested Distincts");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&]{rejects([&]{rule.apply(distinct);},"transform method called in Analyzer");});
    Executor executor;auto aliased=std::make_shared<c::Distinct>(std::make_shared<c::SubqueryAlias>("t",source));auto optimized=executor.execute(aliased);
    check(dynamic_cast<const c::Aggregate*>(optimized.get())&&optimized->children()[0]==source&&optimized->missing_input().empty(),"real Once/FixedPoint batches consume both source rules in order");
}
}
int main(){try{alias_contracts();distinct_contracts();std::cout<<"Alias and distinct source-rule contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
