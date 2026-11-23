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
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
namespace c=cspark::catalyst; namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr; using Expr=c::Expression::Ptr; using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &e) { if(std::string(e.what()).find(text)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected error: "+text);
}
class Source final : public c::LeafNode {
public:
    Source(Attrs attrs,std::optional<int64_t> bound=3,Attrs metadata={},c::ExpressionSet constraints={})
        : attrs_(std::move(attrs)),bound_(bound),metadata_(std::move(metadata)),constraints_(std::move(constraints)) {}
    Attrs output() const override { return attrs_; }
    Attrs metadata_output() const override { return metadata_; }
    std::optional<int64_t> max_rows() const override { return bound_; }
    std::string node_name() const override { return "JoinSourceFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(attrs_,bound_,metadata_,constraints_); }
    bool same_parameters(const c::LogicalPlan &other) const override {
        const auto &source=static_cast<const Source &>(other);
        if(bound_!=source.bound_ || attrs_.size()!=source.attrs_.size() || metadata_.size()!=source.metadata_.size() || !(constraints_==source.constraints_))return false;
        for(size_t i=0;i<attrs_.size();++i)if(!attrs_[i]->fast_equals(*source.attrs_[i]))return false;
        for(size_t i=0;i<metadata_.size();++i)if(!metadata_[i]->fast_equals(*source.metadata_[i]))return false;
        return true;
    }
    size_t parameter_hash() const override { return attrs_.size(); }
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions &) const override { return constraints_; }
private:
    const Attrs attrs_;const std::optional<int64_t> bound_;const Attrs metadata_;const c::ExpressionSet constraints_;
};
auto attribute(const char *name) { return std::make_shared<c::AttributeReference>(name,d::LogicalType::BOOLEAN,false); }
void output_contracts() {
    auto a=attribute("a"),b=attribute("b"),lm=attribute("lm"),rm=attribute("rm"),exists=attribute("exists");
    auto left=std::make_shared<Source>(Attrs{a},3,Attrs{lm}),right=std::make_shared<Source>(Attrs{b},4,Attrs{rm});
    struct Case { c::JoinType::Ptr type;size_t width;bool left_nullable,right_nullable;bool left_only_metadata; };
    const std::vector<Case> cases{
        {std::make_shared<c::Inner>(),2,false,false,false},{std::make_shared<c::Cross>(),2,false,false,false},
        {std::make_shared<c::LeftOuter>(),2,false,true,false},{std::make_shared<c::LeftSingle>(),2,false,true,false},
        {std::make_shared<c::RightOuter>(),2,true,false,false},{std::make_shared<c::FullOuter>(),2,true,true,false},
        {std::make_shared<c::LeftSemi>(),1,false,false,true},{std::make_shared<c::LeftAnti>(),1,false,false,true},
        {std::make_shared<c::ExistenceJoin>(exists),2,false,false,true}};
    for(const auto &value : cases) {
        auto join=std::make_shared<c::Join>(left,right,value.type);
        auto output=join->output();auto metadata=join->metadata_output();
        check(output.size()==value.width && output[0]->expr_id()==a->expr_id() && output[0]->nullable()==value.left_nullable,"join family left output identity/nullability");
        if(value.width==2)check(output[1]->expr_id()==(value.left_only_metadata?exists:b)->expr_id() && output[1]->nullable()==value.right_nullable,"join family right/existence identity/nullability");
        check(metadata.size()==(value.left_only_metadata?1u:2u) && metadata[0]==lm,"join family metadata follows source visibility");
        if(metadata.size()==2)check(metadata[1]==rm && !metadata[1]->nullable(),"metadata concatenation does not apply data-column outer nullability");
        check(join->resolved() && join->has_own_pattern(c::TreePattern::JOIN),"basic join resolution and intrinsic pattern");
    }
    check(!a->nullable() && !b->nullable(),"outer join output rewriting preserves original attributes");
    auto natural=std::make_shared<c::Join>(left,right,std::make_shared<c::NaturalJoin>(std::make_shared<c::Inner>()));
    auto using_join=std::make_shared<c::Join>(left,right,std::make_shared<c::UsingJoin>(std::make_shared<c::Inner>(),std::vector<std::string>{"a"}));
    check(!natural->resolved() && natural->resolved_except_natural() && !using_join->resolved(),"Natural/Using require analyzer elimination even after other checks");
    check(natural->has_own_pattern(c::TreePattern::NATURAL_LIKE_JOIN) && !natural->has_own_pattern(c::TreePattern::INNER_LIKE_JOIN),"wrapper join pattern does not inherit wrapped strategy family");
    check(std::make_shared<c::Join>(left,right,std::make_shared<c::LeftSingle>())->has_own_pattern(c::TreePattern::OUTER_JOIN),"LeftSingle is an outer join pattern");
    check(!std::make_shared<c::Join>(left,right,std::make_shared<c::ExistenceJoin>(exists))->has_own_pattern(c::TreePattern::LEFT_SEMI_OR_ANTI_JOIN),"ExistenceJoin is not a semi/anti pattern");
}
void bounds_and_resolution() {
    auto a=attribute("a"),b=attribute("b");
    auto source=[&](bool l,std::optional<int64_t> bound) { return std::make_shared<Source>(Attrs{l?a:b},bound); };
    auto maximum=std::numeric_limits<int64_t>::max();
    check(std::make_shared<c::Join>(source(true,3),source(false,4),std::make_shared<c::Inner>())->max_rows()==12,"inner product bound");
    check(std::make_shared<c::Join>(source(true,3),source(false,0),std::make_shared<c::LeftOuter>())->max_rows()==3,"left-preserving empty right bound");
    check(std::make_shared<c::Join>(source(true,0),source(false,4),std::make_shared<c::RightOuter>())->max_rows()==4,"right-preserving empty left bound");
    check(std::make_shared<c::Join>(source(true,1),source(false,1),std::make_shared<c::FullOuter>())->max_rows()==2,"full outer bound includes unmatched rows on both sides");
    check(!std::make_shared<c::Join>(source(true,1),source(false,maximum),std::make_shared<c::FullOuter>())->max_rows(),"full outer sum overflow yields unknown");
    check(!std::make_shared<c::Join>(source(true,maximum),source(false,2),std::make_shared<c::Inner>())->max_rows(),"product overflow uses arbitrary precision then yields unknown");
    check(std::make_shared<c::Join>(source(true,7),source(false,{}),std::make_shared<c::LeftSemi>())->max_rows()==7,"semi does not require right bound");
    check(std::make_shared<c::Join>(source(true,7),source(false,0),std::make_shared<c::LeftSingle>())->max_rows_per_partition()==7,"unoverridden per-partition default calls actual Join maxRows");
    check(!std::make_shared<c::Join>(source(true,7),source(false,2),std::make_shared<c::ExistenceJoin>(attribute("exists")))->max_rows(),"existence does not invent a stronger bound than source");
    auto left=source(true,3),right=source(false,4);
    auto duplicate=std::make_shared<c::Join>(left,left,std::make_shared<c::Inner>());
    check(!duplicate->duplicate_resolved() && !duplicate->resolved(),"duplicate full ExprIds prevent resolved join");
    check(std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>())->duplicate_resolved(),"distinct identities permit join");
    auto integer=std::make_shared<c::Literal>(d::Value::INTEGER(1));
    check(!std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>(),integer)->resolved(),"Join owns boolean condition resolution unlike Filter");
    c::ExprId::ProcessId first_process{},second_process{};second_process[0]=1;
    auto first=std::make_shared<c::AttributeReference>("same",d::LogicalType::BOOLEAN,false,c::Metadata{},c::ExprId(8,first_process));
    auto second=std::make_shared<c::AttributeReference>("same",d::LogicalType::BOOLEAN,false,c::Metadata{},c::ExprId(8,second_process));
    check(std::make_shared<c::Join>(std::make_shared<Source>(Attrs{first}),std::make_shared<Source>(Attrs{second}),std::make_shared<c::Inner>())->duplicate_resolved(),"same numeric ExprId and name from different process UUIDs are distinct");
    auto unresolved=c::UnresolvedAttribute::quoted("missing");
    check(!std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>(),unresolved)->resolved(),"unresolved condition short-circuits type access");
    auto unresolved_child=std::make_shared<c::Project>(c::Project::ProjectList{unresolved},left);
    check(!std::make_shared<c::Join>(unresolved_child,right,std::make_shared<c::Inner>())->resolved(),"unresolved child short-circuits duplicate output identity access");
}
void constraints_and_canonicalization() {
    auto a=attribute("a"),b=attribute("b");
    auto left=std::make_shared<Source>(Attrs{a},3,Attrs{},c::ExpressionSet({a}));
    auto right=std::make_shared<Source>(Attrs{b},4,Attrs{},c::ExpressionSet({b}));
    for(const auto &name : {"inner","cross","left","right","full","semi","anti"}) {
        auto join=std::make_shared<c::Join>(left,right,c::JoinType::parse(name));
        auto constraints=join->constraints({});const std::string type=name;
        check(constraints.contains(a)==(type=="inner"||type=="cross"||type=="left"||type=="semi"||type=="anti"),"join preserves only valid left constraints");
        check(constraints.contains(b)==(type=="inner"||type=="cross"||type=="right"),"join preserves only valid right constraints");
    }
    check(std::make_shared<c::Join>(left,right,std::make_shared<c::LeftSingle>())->constraints({}).contains(a),"LeftSingle preserves left constraints for unmatched right rows");
    auto existence=std::make_shared<c::Join>(left,right,std::make_shared<c::ExistenceJoin>(attribute("exists")));
    check(existence->constraints({}).contains(a) && !existence->constraints({}).contains(b),"existence join preserves only left constraints");
    auto bare_left=std::make_shared<Source>(Attrs{a}),bare_right=std::make_shared<Source>(Attrs{b});
    auto condition=std::make_shared<c::And>(a,b);
    auto inner=std::make_shared<c::Join>(bare_left,bare_right,std::make_shared<c::Inner>(),condition);
    check(inner->constraints({}).contains(a) && inner->constraints({}).contains(b),"inner condition conjuncts become constraints");
    auto semi=std::make_shared<c::Join>(bare_left,bare_right,std::make_shared<c::LeftSemi>(),condition);
    check(semi->constraints({}).contains(a) && !semi->constraints({}).contains(b),"semi condition constraints are filtered to output attributes");
    auto anti_constraints=std::make_shared<c::Join>(bare_left,bare_right,std::make_shared<c::LeftAnti>(),condition)->constraints({});
    check(!anti_constraints.contains(a) && !anti_constraints.contains(b),"anti condition cannot be asserted for surviving left rows; intrinsic non-null output facts remain legal");
    check(std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>())->constraints({false}).empty(),"constraint propagation disabled");
    c::JoinHint hint{c::HintInfo{c::BROADCAST},{}};
    auto hinted=std::make_shared<c::Join>(bare_left,bare_right,std::make_shared<c::Inner>(),condition,hint);
    check(!hinted->fast_equals(*inner) && hinted->canonicalized()->fast_equals(*inner->canonicalized()),"canonicalization drops hint after generic expression and child normalization");
    check(hinted->hint()==hint && std::static_pointer_cast<const c::Join>(hinted->canonicalized())->hint().is_empty(),"hint removal is immutable");
    auto empty=std::make_shared<c::Join>(left,right,std::make_shared<c::Inner>());
    check(empty->arg_string(10).find("hint")==std::string::npos && hinted->arg_string(10).find("broadcast")!=std::string::npos,"diagnostics omit absent hints and show real hint");
    auto clone=std::static_pointer_cast<const c::Join>(hinted->clone());
    check(clone->fast_equals(*hinted) && clone->hint()==hint,"Join clone retains all fields");
    rejects([&]{hinted->stats(c::StatisticsOptions{true});},"_LEGACY_ERROR_TEMP_3114");
    check(hinted->distinct_keys({}).empty(),"non-equi Join does not invent distinct keys");
}
}
int main() {
    try { output_contracts();bounds_and_resolution();constraints_and_canonicalization();std::cout<<"Join logical contracts passed\n";return 0; }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }
}
