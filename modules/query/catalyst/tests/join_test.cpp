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
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
namespace c=lemo::catalyst; namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr; using Expr=c::Expression::Ptr; using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected error: "+text);
}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Source final:public c::LeafNode {
    using Local=std::tuple<Attrs,std::optional<int64_t>,Attrs,c::ExpressionSet>;using Stored=typename c::FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,std::optional<int64_t>bound=3,Attrs metadata={},c::ExpressionSet constraints={}){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Local>::store(access,Local(std::move(attrs),bound,std::move(metadata),std::move(constraints)))}};}
    Local values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return std::get<0>(values());}
    Attrs metadata_output()const override{return std::get<2>(values());}
    std::optional<int64_t>max_rows()const override{return std::get<1>(values());}
    std::string node_name()const override{return "JoinSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{const auto data=values();return make<Source>(std::get<0>(data),std::get<1>(data),std::get<2>(data),std::get<3>(data));}
    bool same_parameters(const c::LogicalPlan&other)const override{
        const auto left=values(),right=static_cast<const Source&>(other).values();
        const auto &a=std::get<0>(left),&b=std::get<0>(right),&am=std::get<2>(left),&bm=std::get<2>(right);
        if(std::get<1>(left)!=std::get<1>(right)||a.size()!=b.size()||am.size()!=bm.size()||!(std::get<3>(left)==std::get<3>(right)))return false;
        for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;
        for(size_t i=0;i<am.size();++i)if(!am[i]->fast_equals(*bm[i]))return false;return true;
    }
    size_t parameter_hash()const override{return output().size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return std::get<3>(values());}
private:c::PlanningFields<Stored>fields_;
};
auto attribute(const char *name) { return make<c::AttributeReference>(name,d::LogicalType::BOOLEAN,false); }
void output_contracts() {
    auto a=attribute("a"),b=attribute("b"),lm=attribute("lm"),rm=attribute("rm"),exists=attribute("exists");
    auto left=make<Source>(Attrs{a},3,Attrs{lm}),right=make<Source>(Attrs{b},4,Attrs{rm});
    struct Case { c::JoinType::Ptr type;size_t width;bool left_nullable,right_nullable;bool left_only_metadata; };
    const std::vector<Case> cases{
        {make<c::Inner>(),2,false,false,false},{make<c::Cross>(),2,false,false,false},
        {make<c::LeftOuter>(),2,false,true,false},{make<c::LeftSingle>(),2,false,true,false},
        {make<c::RightOuter>(),2,true,false,false},{make<c::FullOuter>(),2,true,true,false},
        {make<c::LeftSemi>(),1,false,false,true},{make<c::LeftAnti>(),1,false,false,true},
        {make<c::ExistenceJoin>(exists),2,false,false,true}};
    for(const auto &value : cases) {
        auto join=make<c::Join>(left,right,value.type);
        auto output=join->output();auto metadata=join->metadata_output();
        check(output.size()==value.width && output[0]->expr_id()==a->expr_id() && output[0]->nullable()==value.left_nullable,"join family left output identity/nullability");
        if(value.width==2)check(output[1]->expr_id()==(value.left_only_metadata?exists:b)->expr_id() && output[1]->nullable()==value.right_nullable,"join family right/existence identity/nullability");
        check(metadata.size()==(value.left_only_metadata?1u:2u) && metadata[0]==lm,"join family metadata follows source visibility");
        if(metadata.size()==2)check(metadata[1]==rm && !metadata[1]->nullable(),"metadata concatenation does not apply data-column outer nullability");
        check(join->resolved() && join->has_own_pattern(c::TreePattern::JOIN),"basic join resolution and intrinsic pattern");
    }
    check(!a->nullable() && !b->nullable(),"outer join output rewriting preserves original attributes");
    auto natural=make<c::Join>(left,right,make<c::NaturalJoin>(make<c::Inner>()));
    auto using_join=make<c::Join>(left,right,make<c::UsingJoin>(make<c::Inner>(),std::vector<std::string>{"a"}));
    check(!natural->resolved() && natural->resolved_except_natural() && !using_join->resolved(),"Natural/Using require analyzer elimination even after other checks");
    check(natural->has_own_pattern(c::TreePattern::NATURAL_LIKE_JOIN) && !natural->has_own_pattern(c::TreePattern::INNER_LIKE_JOIN),"wrapper join pattern does not inherit wrapped strategy family");
    check(make<c::Join>(left,right,make<c::LeftSingle>())->has_own_pattern(c::TreePattern::OUTER_JOIN),"LeftSingle is an outer join pattern");
    check(!make<c::Join>(left,right,make<c::ExistenceJoin>(exists))->has_own_pattern(c::TreePattern::LEFT_SEMI_OR_ANTI_JOIN),"ExistenceJoin is not a semi/anti pattern");
}
void bounds_and_resolution() {
    auto a=attribute("a"),b=attribute("b");
    auto source=[&](bool l,std::optional<int64_t> bound) { return make<Source>(Attrs{l?a:b},bound); };
    auto maximum=std::numeric_limits<int64_t>::max();
    check(make<c::Join>(source(true,3),source(false,4),make<c::Inner>())->max_rows()==12,"inner product bound");
    check(make<c::Join>(source(true,3),source(false,0),make<c::LeftOuter>())->max_rows()==3,"left-preserving empty right bound");
    check(make<c::Join>(source(true,0),source(false,4),make<c::RightOuter>())->max_rows()==4,"right-preserving empty left bound");
    check(make<c::Join>(source(true,1),source(false,1),make<c::FullOuter>())->max_rows()==2,"full outer bound includes unmatched rows on both sides");
    check(!make<c::Join>(source(true,1),source(false,maximum),make<c::FullOuter>())->max_rows(),"full outer sum overflow yields unknown");
    check(!make<c::Join>(source(true,maximum),source(false,2),make<c::Inner>())->max_rows(),"product overflow uses arbitrary precision then yields unknown");
    check(make<c::Join>(source(true,7),source(false,{}),make<c::LeftSemi>())->max_rows()==7,"semi does not require right bound");
    check(make<c::Join>(source(true,7),source(false,0),make<c::LeftSingle>())->max_rows_per_partition()==7,"unoverridden per-partition default calls actual Join maxRows");
    check(!make<c::Join>(source(true,7),source(false,2),make<c::ExistenceJoin>(attribute("exists")))->max_rows(),"existence does not invent a stronger bound than source");
    auto left=source(true,3),right=source(false,4);
    auto duplicate=make<c::Join>(left,left,make<c::Inner>());
    check(!duplicate->duplicate_resolved() && !duplicate->resolved(),"duplicate full ExprIds prevent resolved join");
    check(make<c::Join>(left,right,make<c::Inner>())->duplicate_resolved(),"distinct identities permit join");
    auto integer=make<c::Literal>(d::Value::INTEGER(1));
    check(!make<c::Join>(left,right,make<c::Inner>(),integer)->resolved(),"Join owns boolean condition resolution unlike Filter");
    c::ExprId::ProcessId first_process{},second_process{};second_process[0]=1;
    auto first=make<c::AttributeReference>("same",d::LogicalType::BOOLEAN,false,c::Metadata{},c::ExprId(8,first_process));
    auto second=make<c::AttributeReference>("same",d::LogicalType::BOOLEAN,false,c::Metadata{},c::ExprId(8,second_process));
    check(make<c::Join>(make<Source>(Attrs{first}),make<Source>(Attrs{second}),make<c::Inner>())->duplicate_resolved(),"same numeric ExprId and name from different process UUIDs are distinct");
    auto unresolved=c::UnresolvedAttribute::quoted("missing");
    check(!make<c::Join>(left,right,make<c::Inner>(),unresolved)->resolved(),"unresolved condition short-circuits type access");
    auto unresolved_child=make<c::Project>(c::Project::ProjectList{unresolved},left);
    check(!make<c::Join>(unresolved_child,right,make<c::Inner>())->resolved(),"unresolved child short-circuits duplicate output identity access");
}
void complete_description_contracts() {
    const auto a = attribute("left"), b = attribute("right");
    const auto left = make<Source>(Attrs{a}), right = make<Source>(Attrs{b});
    const auto exists = attribute("exists");
    const auto existence = make<c::Join>(left, right, make<c::ExistenceJoin>(exists));
    const auto nullable_exists = exists->with_nullability(true);
    const auto nullable_existence = make<c::Join>(left, right, make<c::ExistenceJoin>(nullable_exists));
    check(existence->as_code().find(exists->as_code()) != std::string::npos &&
        nullable_existence->as_code().find(nullable_exists->as_code()) != std::string::npos,
        "Join code rendering includes the ExistenceJoin attribute");
    check(existence->to_json().find(exists->to_json()) != std::string::npos &&
        nullable_existence->to_json().find(nullable_exists->to_json()) != std::string::npos &&
        existence->to_json() != nullable_existence->to_json() && !existence->fast_equals(*nullable_existence),
        "Join JSON and structural identity distinguish ExistenceJoin nullability");
    const auto mark_attribute = exists->with_nullability(true);
    const auto mark = make<c::Join>(left, right, make<c::NullableMarkJoin>(mark_attribute));
    check(mark->as_code().find(mark_attribute->as_code()) != std::string::npos &&
        mark->to_json().find(mark_attribute->to_json()) != std::string::npos,
        "existing native mark role retains its own complete attribute descriptor");
    std::vector<std::string> names{"a,b", "quote\"", "", "duplicate", "duplicate"};
    for (int i = 0; i < 27; ++i) names.push_back("using_column_" + std::to_string(i));
    const auto using_join = make<c::Join>(left, right, make<c::UsingJoin>(make<c::LeftOuter>(), names));
    const auto natural = make<c::Join>(left, right, make<c::NaturalJoin>(make<c::RightOuter>()));
    check(using_join->as_code().find("UsingJoin(LeftOuter,Seq(") != std::string::npos &&
        using_join->to_json().find("\"tpe\":{\"object\":\"LeftOuter\"}") != std::string::npos &&
        natural->as_code().find("NaturalJoin(RightOuter)") != std::string::npos &&
        natural->to_json().find("\"product-class\":\"NaturalJoin\"") != std::string::npos,
        "wrapper descriptions retain their source role and nested join type");
    for (const auto &name : names) {
        const auto quoted = c::AnyTreeNode::quote_json(name);
        check(using_join->as_code().find(quoted) != std::string::npos && using_join->to_json().find(quoted) != std::string::npos,
            "UsingJoin complete diagnostics quote every column without display truncation");
    }
    const auto combined = make<c::Join>(left, right, make<c::UsingJoin>(make<c::Inner>(), std::vector<std::string>{"a,b"}));
    const auto split = make<c::Join>(left, right, make<c::UsingJoin>(make<c::Inner>(), std::vector<std::string>{"a", "b"}));
    check(combined->as_code() != split->as_code() && combined->to_json() != split->to_json(),
        "one column containing punctuation differs from two source column names");
    const auto predicate = make<c::And>(a, b);
    const c::JoinHint hints{c::HintInfo{}, c::HintInfo{c::SHUFFLE_HASH}};
    const auto hinted = make<c::Join>(left, right, make<c::Inner>(), predicate, hints);
    const auto plain = make<c::Join>(left, right, make<c::Inner>());
    check(hinted->as_code().find("JoinHint(Some(HintInfo(None)),Some(HintInfo(Some(\"shuffle_hash\"))))") != std::string::npos &&
        hinted->to_json().find("\"leftHint\":{\"strategy\":null},\"rightHint\":{\"strategy\":\"shuffle_hash\"}") != std::string::npos &&
        plain->as_code().find("None,JoinHint(None,None)") != std::string::npos,
        "Join condition and hint diagnostics preserve None versus present empty HintInfo and both sides");
    const auto rewritten = cast<const c::Join>(hinted->with_new_children({right, left}));
    const auto clone = cast<const c::Join>(hinted->clone());
    check(rewritten && rewritten->left() == right && rewritten->right() == left && rewritten->condition() == hinted->condition() &&
        rewritten->hint() == hints && clone && clone->as_code() == hinted->as_code() && clone->to_json() == hinted->to_json() &&
        clone->fast_equals(*hinted) && clone->hash_code() == hinted->hash_code(),
        "Join child replacement and clone preserve all five Product fields and structural identity");
}
auto constraints_and_canonicalization() {
    auto a=attribute("a"),b=attribute("b");
    auto left=make<Source>(Attrs{a},3,Attrs{},c::ExpressionSet({a}));
    auto right=make<Source>(Attrs{b},4,Attrs{},c::ExpressionSet({b}));
    for(const auto &name : {"inner","cross","left","right","full","semi","anti"}) {
        auto join=make<c::Join>(left,right,c::JoinType::parse(name));
        auto constraints=join->constraints({});const std::string type=name;
        check(constraints.contains(a)==(type=="inner"||type=="cross"||type=="left"||type=="semi"||type=="anti"),"join preserves only valid left constraints");
        check(constraints.contains(b)==(type=="inner"||type=="cross"||type=="right"),"join preserves only valid right constraints");
    }
    check(make<c::Join>(left,right,make<c::LeftSingle>())->constraints({}).contains(a),"LeftSingle preserves left constraints for unmatched right rows");
    auto existence=make<c::Join>(left,right,make<c::ExistenceJoin>(attribute("exists")));
    check(existence->constraints({}).contains(a) && !existence->constraints({}).contains(b),"existence join preserves only left constraints");
    auto bare_left=make<Source>(Attrs{a}),bare_right=make<Source>(Attrs{b});
    auto condition=make<c::And>(a,b);
    auto inner=make<c::Join>(bare_left,bare_right,make<c::Inner>(),condition);
    check(inner->constraints({}).contains(a) && inner->constraints({}).contains(b),"inner condition conjuncts become constraints");
    auto semi=make<c::Join>(bare_left,bare_right,make<c::LeftSemi>(),condition);
    check(semi->constraints({}).contains(a) && !semi->constraints({}).contains(b),"semi condition constraints are filtered to output attributes");
    auto anti_constraints=make<c::Join>(bare_left,bare_right,make<c::LeftAnti>(),condition)->constraints({});
    check(!anti_constraints.contains(a) && !anti_constraints.contains(b),"anti condition cannot be asserted for surviving left rows; intrinsic non-null output facts remain legal");
    check(make<c::Join>(left,right,make<c::Inner>())->constraints({false}).empty(),"constraint propagation disabled");
    c::JoinHint hint{c::HintInfo{c::BROADCAST},{}};
    auto hinted=make<c::Join>(bare_left,bare_right,make<c::Inner>(),condition,hint);
    check(!hinted->fast_equals(*inner) && hinted->canonicalized()->fast_equals(*inner->canonicalized()),"canonicalization drops hint after generic expression and child normalization");
    check(hinted->hint()==hint && cast<const c::Join>(hinted->canonicalized())->hint().is_empty(),"hint removal is immutable");
    auto empty=make<c::Join>(left,right,make<c::Inner>());
    check(empty->arg_string(10).find("hint")==std::string::npos && hinted->arg_string(10).find("broadcast")!=std::string::npos,"diagnostics omit absent hints and show real hint");
    auto clone=cast<const c::Join>(hinted->clone());
    check(clone->fast_equals(*hinted) && clone->hint()==hint,"Join clone retains all fields");
    rejects([&]{hinted->stats(c::StatisticsOptions{true});},"_LEGACY_ERROR_TEMP_3114");
    check(hinted->distinct_keys({}).empty(),"non-equi Join does not invent distinct keys");
    return hinted;
}
}

TEST(Join, OutputContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { output_contracts(); });
}

TEST(Join, BoundsAndResolution) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { bounds_and_resolution(); });
}

TEST(Join, CompleteDescriptionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { complete_description_contracts(); });
}

TEST(Join, ConstraintsAndCanonicalizationAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](c::PlanningOwnerAccess &){return constraints_and_canonicalization();});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto join=access.borrow(root);check(join->resolved() && join->output().size()==2 && join->hint()==c::JoinHint{c::HintInfo{c::BROADCAST},{}} && join->clone()->fast_equals(*join),"Root retains join children, condition and complete hint value across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
