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
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>

namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
template<class T,class... Args>auto make(Args&&... args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(c::PlanningBorrow<U> value){auto access=c::CurrentAccess::get();return access.cast<const T>(value);}
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F>void rejects(F action,const std::string &text) {
    try { action(); }catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}
    throw std::runtime_error("expected error: "+text);
}
auto integer(int32_t value) { return make<c::Literal>(d::Value::INTEGER(value)); }
class Source final:public c::LeafNode {
private:
    using Values=std::tuple<Attrs,std::optional<int64_t>,std::vector<c::ExpressionSet>,c::Statistics>;
    using Stored=c::FieldCodec<Values>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored,int,int,int> fields;};
    friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,std::optional<int64_t> bound=20,
        c::DistinctKeys keys={},c::Statistics stats=c::Statistics(400,20)){
        return {capture_origin(),prepare_children(access,{}),
            {c::FieldCodec<Values>::store(access,Values(std::move(attrs),bound,std::vector<c::ExpressionSet>(keys.begin(),keys.end()),std::move(stats))),0,0,0}};
    }
    Values values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Attrs attrs()const{return std::get<0>(values());}
    std::optional<int64_t> bound()const{return std::get<1>(values());}
    c::DistinctKeys keys()const{const auto result=std::get<2>(values());return {result.begin(),result.end()};}
    c::Statistics statistics()const{return std::get<3>(values());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept
        :LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return attrs();}
    Attrs metadata_output()const override{return attrs();}
    std::optional<int64_t>max_rows()const override{++bound_calls();return bound();}
    std::optional<int64_t>max_rows_per_partition()const override{return 8;}
    c::SortOrder::Ordering output_ordering()const override{return attrs().empty()?c::SortOrder::Ordering{}:c::SortOrder::Ordering{make<c::SortOrder>(attrs()[0],c::SortDirection::ascending())};}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{++stats_calls();return statistics();}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{++key_calls();return o.propagate_distinct_keys_enabled?keys():c::DistinctKeys{};}
    std::string node_name()const override{return "LimitSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    int &bound_calls()const{return fields_.get<1>();}
    int &stats_calls()const{return fields_.get<2>();}
    int &key_calls()const{return fields_.get<3>();}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return make<Source>(attrs(),bound(),keys(),statistics());}
    bool same_parameters(const c::LogicalPlan&p)const override{
        const auto&s=static_cast<const Source&>(p);if(bound()!=s.bound()||attrs().size()!=s.attrs().size()||keys()!=s.keys()||!(statistics()==s.statistics()))return false;
        for(size_t i=0;i<attrs().size();++i)if(!attrs()[i]->fast_equals(*s.attrs()[i]))return false;return true;
    }
    size_t parameter_hash()const override{return attrs().size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return attrs().empty()?c::ExpressionSet{}:c::ExpressionSet({attrs()[0]});}
private:
    mutable c::PlanningFields<Stored,int,int,int> fields_;
};
void bounds_and_ordering(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::BOOLEAN);
    auto source=make<Source>(Attrs{a});auto one=integer(1);
    auto local=make<c::LocalLimit>(one,source);auto global=make<c::GlobalLimit>(one,local);
    auto offset=make<c::Offset>(integer(3),source);auto tail=make<c::Tail>(one,source);
    check(!local->max_rows() && local->max_rows_per_partition()==1,"LocalLimit supplies only per-partition bound");
    check(global->max_rows()==1 && global->max_rows_per_partition()==1,"GlobalLimit bounds total and inherits per-partition maximum default");
    check(offset->max_rows()==17 && offset->max_rows_per_partition()==17,"Offset uses child total bound and base per-partition default");
    check(make<c::Offset>(integer(30),source)->max_rows()==0,"Offset clamps depleted bound to zero");
    check(make<c::GlobalLimit>(integer(30),source)->max_rows()==30,"global bound preserves source literal rather than inventing child-bound min optimization");
    check(tail->max_rows()==1 && tail->max_rows_per_partition()==1,"Tail total bound follows source");
    for(const Ptr&p:{Ptr(local),Ptr(global),Ptr(offset),Ptr(tail)})check(p->same_output(*source)&&p->metadata_output()==source->metadata_output()&&p->resolved()&&p->constraints({}).contains(a),"row-boundary nodes preserve output metadata resolution and child constraints");
    check(global->output_ordering().empty(),"GlobalLimit does not promise order across its physical coordination boundary");
    for(const Ptr&p:{Ptr(local),Ptr(offset),Ptr(tail)})check(p->output_ordering().size()==1&&p->output_ordering()[0]->fast_equals(*source->output_ordering()[0]),"local/offset/tail preserve child ordering guarantee");
    check(local->has_own_pattern(c::TreePattern::LIMIT)&&global->has_own_pattern(c::TreePattern::LIMIT)&&!tail->has_own_pattern(c::TreePattern::LIMIT)&&!offset->has_own_pattern(c::TreePattern::LIMIT),"LIMIT pattern is specific to local/global source nodes");
    check(!make<c::GlobalLimit>(make<c::Literal>(d::Value::BIGINT(1)),source)->max_rows(),"source IntegerLiteral extractor does not silently cast BIGINT");
    check(!make<c::GlobalLimit>(make<c::Literal>(d::Value(d::LogicalType::INTEGER)),source)->max_rows(),"typed NULL is not IntegerLiteral");
    auto alias=make<c::Alias>(one,"n");source->bound_calls()=0;
    check(!make<c::Offset>(alias,source)->max_rows()&&source->bound_calls()==0,"unmatched literal shape does not evaluate expression or inspect child bound");
    check(!make<c::Offset>(one,make<Source>(Attrs{a},std::nullopt))->max_rows(),"unknown child bound remains unknown");
    auto maximum=make<Source>(Attrs{a},std::numeric_limits<int64_t>::max());
    check(make<c::Offset>(integer(-1),maximum)->max_rows()==0,"pre-analysis invalid negative Offset retains defined JVM Long wrap behavior");
    auto clone=as<c::LocalLimit>(local->clone());check(clone->fast_equals(*local),"LocalLimit clone preserves expression and child");
    auto rewritten=global->transform_expressions([](const Expr&e)->std::optional<Expr>{if(bool(as<c::Literal>(e)))return integer(2);return {};});
    check(as<c::GlobalLimit>(rewritten)->max_rows()==2&&global->max_rows()==1,"expression rewrite updates immutable row boundary");
}
void extractors(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);auto source=make<Source>(Attrs{a});
    auto limit=as<c::GlobalLimit>(c::Limit::apply(integer(5),source));
    auto match=c::Limit::unapply(*limit);check(match&&c::IntegerLiteral::unapply(*match->first)==5&&match->second==source,"Limit factory and extractor compose Global(Local(child))");
    check(!c::Limit::unapply(*make<c::GlobalLimit>(integer(5),make<c::LocalLimit>(integer(6),source))),"Limit extractor requires structural equality of both expressions");
    check(!c::Limit::unapply(*make<c::GlobalLimit>(integer(5),source)),"Limit extractor requires actual LocalLimit child");
    auto shape=make<c::GlobalLimit>(integer(5),make<c::Offset>(integer(3),make<c::LocalLimit>(integer(8),source)));
    auto matched=c::OffsetAndLimit::unapply(*shape);check(matched&&std::get<0>(*matched)==3&&std::get<1>(*matched)==5&&std::get<2>(*matched)==source,"OffsetAndLimit matches optimizer-pushed local limit and returns offset first");
    check(!c::OffsetAndLimit::unapply(*make<c::GlobalLimit>(integer(5),make<c::Offset>(integer(3),make<c::LocalLimit>(integer(9),source)))),"OffsetAndLimit rejects inconsistent local/global counts");
    auto wrapped=c::LimitAndOffset::unapply(*make<c::Offset>(integer(3),limit));check(wrapped&&std::get<0>(*wrapped)==5&&std::get<1>(*wrapped)==3&&std::get<2>(*wrapped)==source,"LimitAndOffset returns limit first and unwraps full pair");
    auto maximum=std::numeric_limits<int32_t>::max();
    auto overflow=make<c::GlobalLimit>(integer(maximum),make<c::Offset>(integer(1),make<c::LocalLimit>(integer(std::numeric_limits<int32_t>::min()),source)));
    check(bool(c::OffsetAndLimit::unapply(*overflow)),"extractor Int addition preserves source JVM wrap without C++ undefined overflow");
}
void keys_and_statistics(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b});c::DistinctKeys singletons{c::ExpressionSet({a}),c::ExpressionSet({b})};
    check(make<c::GlobalLimit>(integer(1),source)->distinct_keys({})==singletons,"one-row global bound establishes every singleton output key");
    check(make<c::LocalLimit>(integer(1),source)->distinct_keys({}).empty(),"one row per partition does not establish any global singleton key");
    check(make<c::Tail>(integer(1),source)->distinct_keys({}).empty(),"Tail retains source key rule rather than borrowing GlobalLimit inference");
    check(make<c::Offset>(integer(19),source)->distinct_keys({})==singletons,"Offset remaining total bound establishes singletons");
    auto composite=c::DistinctKeys{c::ExpressionSet({a,b})};auto keyed=make<Source>(Attrs{a,b},20,composite);
    check(make<c::LocalLimit>(integer(1),keyed)->distinct_keys({})==composite,"LocalLimit preserves existing composite proof");
    check(make<c::GlobalLimit>(integer(2),keyed)->distinct_keys({})==composite,"larger global limit keeps child keys");
    auto disabled=make<c::GlobalLimit>(integer(1),source);check(disabled->distinct_keys({false}).empty(),"disabled propagation bypasses inference");
    check(make<c::GlobalLimit>(integer(1),make<Source>(Attrs{}))->distinct_keys({}).empty(),"empty output does not turn singleton inference into an empty key");
    c::ColumnStat column;column.distinct_count=c::BigInt(8);
    c::Statistics rich(400,20,c::AttributeMap<c::ColumnStat>({{a,column}}),true);auto rich_source=make<Source>(Attrs{a,b},20,c::DistinctKeys{},rich);
    for(bool cbo:{false,true}){
        auto local=make<c::LocalLimit>(integer(1),rich_source);auto stats=local->stats({cbo});
        check(stats.size_in_bytes==400&&stats.row_count==20&&stats.attribute_stats.size()==0&&stats.is_runtime,"nonzero LocalLimit keeps child total cardinality bytes/runtime but clears column stats");
        check(make<c::LocalLimit>(integer(0),rich_source)->stats({cbo})==c::Statistics(1,c::BigInt(0)),"zero LocalLimit returns minimum positive bytes and known zero count");
    }
    auto wide=make<c::Literal>(d::Value::BIGINT(INT64_MAX));
    for(bool cbo:{false,true}) {
        check(make<c::GlobalLimit>(wide,rich_source)->stats({cbo}).row_count==20,
            "BIGINT global count uses exact native value without int4 narrowing");
        check(make<c::LocalLimit>(wide,rich_source)->stats({cbo}).size_in_bytes==400,
            "BIGINT local count conservatively retains child size");
        check(make<c::Offset>(wide,rich_source)->stats({cbo}).row_count==0,
            "BIGINT offset depletes known cardinality using wide metadata arithmetic");
        auto unknown=make<Source>(Attrs{a,b},std::nullopt,c::DistinctKeys{},c::Statistics(400));
        const auto remaining=make<c::Offset>(wide,unknown)->stats({cbo});
        check(!remaining.row_count && remaining.size_in_bytes==400,
            "BIGINT offset with unknown child cardinality cannot prove zero rows");
    }
    for(bool cbo:{false,true})for(const Expr &count:{Expr(make<c::Literal>(d::Value(d::LogicalType::BIGINT))),Expr(make<c::Alias>(wide,"native_count"))}) {
        for(const Ptr &plan:{Ptr(make<c::GlobalLimit>(count,rich_source)),Ptr(make<c::LocalLimit>(count,rich_source)),Ptr(make<c::Offset>(count,rich_source))}) {
            const auto stats=plan->stats({cbo});
            check(!stats.row_count && stats.size_in_bytes==400 && stats.attribute_stats.size()==0,
                "native NULL/nonliteral counts retain size without evaluation, fabricated row counts or column facts");
        }
    }
    auto fresh=make<Source>(Attrs{a});
    check(make<c::LocalLimit>(integer(0),fresh)->stats({})==c::Statistics(1,c::BigInt(0))&&fresh->stats_calls()==1,"zero LocalLimit still reads child statistics before choosing source zero branch");
    auto alias=make<c::Alias>(integer(1),"n");
    rejects([&]{make<c::LocalLimit>(alias,source)->stats({});},"native constant evaluator is required");
    check(make<c::GlobalLimit>(integer(1),source)->stats({}).row_count.has_value(),"GlobalLimit produces source row count estimate");
    check(make<c::Offset>(integer(1),source)->stats({}).row_count.has_value(),"Offset produces source row count estimate");
    check(make<c::Tail>(integer(1),source)->stats({}).row_count.has_value(),"Tail produces source row count estimate");
}
}

TEST(CatalystLimits, BoundsAndOrdering) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { bounds_and_ordering(); });
    host.close();
}

TEST(CatalystLimits, Extractors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { extractors(); });
    host.close();
}

TEST(CatalystLimits, KeysAndStatistics) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { keys_and_statistics(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
