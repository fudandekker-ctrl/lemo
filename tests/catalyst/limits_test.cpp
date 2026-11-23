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
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F>void rejects(F action,const std::string &text) {
    try { action(); }catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}
    throw std::runtime_error("expected error: "+text);
}
auto integer(int32_t value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); }
class Source final:public c::LeafNode {
public:
    Source(Attrs attrs,std::optional<int64_t> bound=20,c::DistinctKeys keys={},c::Statistics stats=c::Statistics(400,20))
        :attrs_(std::move(attrs)),bound_(bound),keys_(std::move(keys)),stats_(std::move(stats)){}
    Attrs output()const override{return attrs_;}
    Attrs metadata_output()const override{return attrs_;}
    std::optional<int64_t>max_rows()const override{++bound_calls;return bound_;}
    std::optional<int64_t>max_rows_per_partition()const override{return 8;}
    c::SortOrder::Ordering output_ordering()const override{return attrs_.empty()?c::SortOrder::Ordering{}:c::SortOrder::Ordering{std::make_shared<c::SortOrder>(attrs_[0],c::SortDirection::ascending())};}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{++stats_calls;return stats_;}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{++key_calls;return o.propagate_distinct_keys_enabled?keys_:c::DistinctKeys{};}
    std::string node_name()const override{return "LimitSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    mutable int bound_calls=0,stats_calls=0,key_calls=0;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(attrs_,bound_,keys_,stats_);}
    bool same_parameters(const c::LogicalPlan&p)const override{
        const auto&s=static_cast<const Source&>(p);if(bound_!=s.bound_||attrs_.size()!=s.attrs_.size()||keys_!=s.keys_||!(stats_==s.stats_))return false;
        for(size_t i=0;i<attrs_.size();++i)if(!attrs_[i]->fast_equals(*s.attrs_[i]))return false;return true;
    }
    size_t parameter_hash()const override{return attrs_.size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return attrs_.empty()?c::ExpressionSet{}:c::ExpressionSet({attrs_[0]});}
private:
    const Attrs attrs_;const std::optional<int64_t>bound_;const c::DistinctKeys keys_;const c::Statistics stats_;
};
void bounds_and_ordering(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
    auto source=std::make_shared<Source>(Attrs{a});auto one=integer(1);
    auto local=std::make_shared<c::LocalLimit>(one,source);auto global=std::make_shared<c::GlobalLimit>(one,local);
    auto offset=std::make_shared<c::Offset>(integer(3),source);auto tail=std::make_shared<c::Tail>(one,source);
    check(!local->max_rows() && local->max_rows_per_partition()==1,"LocalLimit supplies only per-partition bound");
    check(global->max_rows()==1 && global->max_rows_per_partition()==1,"GlobalLimit bounds total and inherits per-partition maximum default");
    check(offset->max_rows()==17 && offset->max_rows_per_partition()==17,"Offset uses child total bound and base per-partition default");
    check(std::make_shared<c::Offset>(integer(30),source)->max_rows()==0,"Offset clamps depleted bound to zero");
    check(std::make_shared<c::GlobalLimit>(integer(30),source)->max_rows()==30,"global bound preserves source literal rather than inventing child-bound min optimization");
    check(tail->max_rows()==1 && tail->max_rows_per_partition()==1,"Tail total bound follows source");
    for(const Ptr&p:{Ptr(local),Ptr(global),Ptr(offset),Ptr(tail)})check(p->same_output(*source)&&p->metadata_output()==source->metadata_output()&&p->resolved()&&p->constraints({}).contains(a),"row-boundary nodes preserve output metadata resolution and child constraints");
    check(global->output_ordering().empty(),"GlobalLimit does not promise order across its physical coordination boundary");
    for(const Ptr&p:{Ptr(local),Ptr(offset),Ptr(tail)})check(p->output_ordering().size()==1&&p->output_ordering()[0]->fast_equals(*source->output_ordering()[0]),"local/offset/tail preserve child ordering guarantee");
    check(local->has_own_pattern(c::TreePattern::LIMIT)&&global->has_own_pattern(c::TreePattern::LIMIT)&&!tail->has_own_pattern(c::TreePattern::LIMIT)&&!offset->has_own_pattern(c::TreePattern::LIMIT),"LIMIT pattern is specific to local/global source nodes");
    check(!std::make_shared<c::GlobalLimit>(std::make_shared<c::Literal>(d::Value::BIGINT(1)),source)->max_rows(),"source IntegerLiteral extractor does not silently cast BIGINT");
    check(!std::make_shared<c::GlobalLimit>(std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER)),source)->max_rows(),"typed NULL is not IntegerLiteral");
    auto alias=std::make_shared<c::Alias>(one,"n");source->bound_calls=0;
    check(!std::make_shared<c::Offset>(alias,source)->max_rows()&&source->bound_calls==0,"unmatched literal shape does not evaluate expression or inspect child bound");
    check(!std::make_shared<c::Offset>(one,std::make_shared<Source>(Attrs{a},std::nullopt))->max_rows(),"unknown child bound remains unknown");
    auto maximum=std::make_shared<Source>(Attrs{a},std::numeric_limits<int64_t>::max());
    check(std::make_shared<c::Offset>(integer(-1),maximum)->max_rows()==0,"pre-analysis invalid negative Offset retains defined JVM Long wrap behavior");
    auto clone=std::static_pointer_cast<const c::LocalLimit>(local->clone());check(clone->fast_equals(*local),"LocalLimit clone preserves expression and child");
    auto rewritten=global->transform_expressions([](const Expr&e)->std::optional<Expr>{if(dynamic_cast<const c::Literal*>(e.get()))return integer(2);return {};});
    check(std::static_pointer_cast<const c::GlobalLimit>(rewritten)->max_rows()==2&&global->max_rows()==1,"expression rewrite updates immutable row boundary");
}
void extractors(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);auto source=std::make_shared<Source>(Attrs{a});
    auto limit=std::static_pointer_cast<const c::GlobalLimit>(c::Limit::apply(integer(5),source));
    auto match=c::Limit::unapply(*limit);check(match&&c::IntegerLiteral::unapply(*match->first)==5&&match->second==source,"Limit factory and extractor compose Global(Local(child))");
    check(!c::Limit::unapply(c::GlobalLimit(integer(5),std::make_shared<c::LocalLimit>(integer(6),source))),"Limit extractor requires structural equality of both expressions");
    check(!c::Limit::unapply(c::GlobalLimit(integer(5),source)),"Limit extractor requires actual LocalLimit child");
    auto shape=std::make_shared<c::GlobalLimit>(integer(5),std::make_shared<c::Offset>(integer(3),std::make_shared<c::LocalLimit>(integer(8),source)));
    auto matched=c::OffsetAndLimit::unapply(*shape);check(matched&&std::get<0>(*matched)==3&&std::get<1>(*matched)==5&&std::get<2>(*matched)==source,"OffsetAndLimit matches optimizer-pushed local limit and returns offset first");
    check(!c::OffsetAndLimit::unapply(c::GlobalLimit(integer(5),std::make_shared<c::Offset>(integer(3),std::make_shared<c::LocalLimit>(integer(9),source)))),"OffsetAndLimit rejects inconsistent local/global counts");
    auto wrapped=c::LimitAndOffset::unapply(c::Offset(integer(3),limit));check(wrapped&&std::get<0>(*wrapped)==5&&std::get<1>(*wrapped)==3&&std::get<2>(*wrapped)==source,"LimitAndOffset returns limit first and unwraps full pair");
    auto maximum=std::numeric_limits<int32_t>::max();
    auto overflow=std::make_shared<c::GlobalLimit>(integer(maximum),std::make_shared<c::Offset>(integer(1),std::make_shared<c::LocalLimit>(integer(std::numeric_limits<int32_t>::min()),source)));
    check(bool(c::OffsetAndLimit::unapply(*overflow)),"extractor Int addition preserves source JVM wrap without C++ undefined overflow");
}
void keys_and_statistics(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b});c::DistinctKeys singletons{c::ExpressionSet({a}),c::ExpressionSet({b})};
    check(std::make_shared<c::GlobalLimit>(integer(1),source)->distinct_keys({})==singletons,"one-row global bound establishes every singleton output key");
    check(std::make_shared<c::LocalLimit>(integer(1),source)->distinct_keys({}).empty(),"one row per partition does not establish any global singleton key");
    check(std::make_shared<c::Tail>(integer(1),source)->distinct_keys({}).empty(),"Tail retains source key rule rather than borrowing GlobalLimit inference");
    check(std::make_shared<c::Offset>(integer(19),source)->distinct_keys({})==singletons,"Offset remaining total bound establishes singletons");
    auto composite=c::DistinctKeys{c::ExpressionSet({a,b})};auto keyed=std::make_shared<Source>(Attrs{a,b},20,composite);
    check(std::make_shared<c::LocalLimit>(integer(1),keyed)->distinct_keys({})==composite,"LocalLimit preserves existing composite proof");
    check(std::make_shared<c::GlobalLimit>(integer(2),keyed)->distinct_keys({})==composite,"larger global limit keeps child keys");
    auto disabled=std::make_shared<c::GlobalLimit>(integer(1),source);check(disabled->distinct_keys({false}).empty(),"disabled propagation bypasses inference");
    check(std::make_shared<c::GlobalLimit>(integer(1),std::make_shared<Source>(Attrs{}))->distinct_keys({}).empty(),"empty output does not turn singleton inference into an empty key");
    c::ColumnStat column;column.distinct_count=c::BigInt(8);
    c::Statistics rich(400,20,c::AttributeMap<c::ColumnStat>({{a,column}}),true);auto rich_source=std::make_shared<Source>(Attrs{a,b},20,c::DistinctKeys{},rich);
    for(bool cbo:{false,true}){
        auto local=std::make_shared<c::LocalLimit>(integer(1),rich_source);auto stats=local->stats({cbo});
        check(stats.size_in_bytes==400&&stats.row_count==20&&stats.attribute_stats.size()==0&&stats.is_runtime,"nonzero LocalLimit keeps child total cardinality bytes/runtime but clears column stats");
        check(std::make_shared<c::LocalLimit>(integer(0),rich_source)->stats({cbo})==c::Statistics(1,c::BigInt(0)),"zero LocalLimit returns minimum positive bytes and known zero count");
    }
    auto fresh=std::make_shared<Source>(Attrs{a});
    check(std::make_shared<c::LocalLimit>(integer(0),fresh)->stats({})==c::Statistics(1,c::BigInt(0))&&fresh->stats_calls==1,"zero LocalLimit still reads child statistics before choosing source zero branch");
    auto alias=std::make_shared<c::Alias>(integer(1),"n");
    rejects([&]{std::make_shared<c::LocalLimit>(alias,source)->stats({});},"native constant evaluator is required");
    check(std::make_shared<c::GlobalLimit>(integer(1),source)->stats({}).row_count.has_value(),"GlobalLimit produces source row count estimate");
    check(std::make_shared<c::Offset>(integer(1),source)->stats({}).row_count.has_value(),"Offset produces source row count estimate");
    check(std::make_shared<c::Tail>(integer(1),source)->stats({}).row_count.has_value(),"Tail produces source row count estimate");
}
}
int main(){try{bounds_and_ordering();extractors();keys_and_statistics();std::cout<<"Row boundary contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
