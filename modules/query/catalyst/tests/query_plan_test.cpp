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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/util/best_effort_lazy_val.hpp"
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <thread>

namespace {
using namespace lemo::catalyst;
class Plan : public QueryPlan<Plan> {protected:Plan(PlanningOwnerAccess &access,PreparedOrigin &&origin)noexcept:QueryPlan<Plan>(access,std::move(origin)){} };
using Ptr = Plan::Ptr;
using Expr = Expression::Ptr;
using Attrs = Plan::Attributes;
using Exprs = Plan::Expressions;
using Children = Plan::Children;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
template<class T,class... Args> auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
auto attr(std::string name, int64_t id, bool nullable = true, duckdb::LogicalType type = duckdb::LogicalType::INTEGER) {
    return make<AttributeReference>(std::move(name), std::move(type), nullable, Metadata{}, ExprId(id));
}
class Relation final : public Plan {
private:
    using Local=std::tuple<std::string,Attrs,Children>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<Relation>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::string source, Attrs attributes) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(std::move(source),std::move(attributes),Children{})))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    std::string source_value() const { return std::get<0>(values()); }
    Attrs attributes_value() const { return std::get<1>(values()); }
    Children children_value() const { return std::get<2>(values()); }
public:
    Relation(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override { return this->member_view(std::get<2>(fields_.get<0>())); }
    Attrs output() const override { return attributes_value(); }
    AttributeSet produced_attributes() const override { return output_set(); }
    std::string node_name() const override { return "Relation"; }
    std::string arg_string(int32_t) const override { return source_value(); }
    std::string code_arguments() const override { return quote_json(source_value()); }
    JsonFields json_fields() const override { return {{"source", quote_json(source_value())}}; }
protected:
    Exprs expression_arguments() const override { auto values=attributes_value();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Exprs expressions) const override {
        Attrs output;
        for (const auto &e : expressions) {
            auto a = cast<const Attribute>(e);
            if (!a) throw std::invalid_argument("Relation requires Attribute");
            output.push_back(std::move(a));
        }
        return make<Relation>(source_value(), std::move(output));
    }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "Relation children"); return make<Relation>(source_value(), attributes_value()); }
    bool same_parameters(const Plan &other) const override {
        const auto &r = dynamic_cast<const Relation &>(other);
        const auto attributes=attributes_value(),other_attributes=r.attributes_value();
        if (source_value() != r.source_value() || attributes.size() != other_attributes.size()) return false;
        for (size_t i = 0; i < attributes.size(); ++i) if (!attributes[i]->fast_equals(*other_attributes[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = std::hash<std::string>{}(source_value()); for (const auto &a : attributes_value()) h ^= a->hash_code() + (h << 6); return h; }
private:
    PlanningFields<Stored> fields_;
};
class Project final : public Plan {
private:
    using Local=std::tuple<Exprs,Children>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<Project>;
    static GCArgs prepare(PlanningOwnerAccess &access,Exprs list, Ptr child) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(std::move(list),Children{std::move(child)})))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    Exprs list_value() const { return std::get<0>(values()); }
    Children children_value() const { return std::get<1>(values()); }
public:
    Project(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override { return this->member_view(std::get<1>(fields_.get<0>())); }
    Attrs output() const override {
        Attrs result;
        for (const auto &e : list_value()) result.push_back(dynamic_cast<const NamedExpression &>(*e).to_attribute());
        return result;
    }
    std::string node_name() const override { return "Project"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return list_value(); }
    Ptr copy_with_expressions(Exprs expressions) const override { return make<Project>(std::move(expressions), children()[0]); }
    Ptr copy_with_children(Children children) const override { return make<Project>(list_value(), children.at(0)); }
    bool same_parameters(const Plan &other) const override {
        const auto &p = dynamic_cast<const Project &>(other);
        const auto list=list_value(),other_list=p.list_value();
        if (list.size() != other_list.size()) return false;
        for (size_t i = 0; i < list.size(); ++i) if (!list[i]->fast_equals(*other_list[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = 0; for (const auto &e : list_value()) h ^= e->hash_code() + (h << 6); return h; }
private:
    PlanningFields<Stored> fields_;
};
class Filter final : public Plan {
private:
    using Local=std::tuple<Expr,Children>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<Filter>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr condition, Ptr child) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(std::move(condition),Children{std::move(child)})))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    Expr condition_value() const { return std::get<0>(values()); }
    Children children_value() const { return std::get<1>(values()); }
public:
    Filter(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override { return this->member_view(std::get<1>(fields_.get<0>())); }
    Attrs output() const override { return children()[0]->output(); }
    std::string node_name() const override { return "Filter"; }
    std::string arg_string(int32_t) const override { return condition_value()->simple_string(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {condition_value()}; }
    Ptr copy_with_expressions(Exprs expressions) const override { return make<Filter>(expressions.at(0), children()[0]); }
    Ptr copy_with_children(Children children) const override { return make<Filter>(condition_value(), children.at(0)); }
    bool same_parameters(const Plan &other) const override { return condition_value()->fast_equals(*dynamic_cast<const Filter &>(other).condition_value()); }
    size_t parameter_hash() const override { return condition_value()->hash_code(); }
private:
    PlanningFields<Stored> fields_;
};
class Join final : public Plan {
private:
    using Local=std::tuple<Children,Expr>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<Join>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left, Ptr right, Expr condition = {}) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(Children{std::move(left),std::move(right)},std::move(condition))))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    Children children_value() const { return std::get<0>(values()); }
    Expr condition_value() const { return std::get<1>(values()); }
public:
    Join(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override { return this->member_view(std::get<0>(fields_.get<0>())); }
    Attrs output() const override {
        auto result = children()[0]->output();
        const auto right_output=children()[1]->output();
        for (const auto &a : right_output) result.push_back(a->with_nullability(true));
        return result;
    }
    std::string node_name() const override { return "LeftOuterJoin"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return condition_value() ? Exprs{condition_value()} : Exprs{}; }
    Ptr copy_with_expressions(Exprs expressions) const override { return make<Join>(children()[0], children()[1], expressions.empty() ? Expr{} : expressions[0]); }
    Ptr copy_with_children(Children children) const override { return make<Join>(children.at(0), children.at(1), condition_value()); }
    bool same_parameters(const Plan &other) const override {
        const auto &j = dynamic_cast<const Join &>(other);
        return (!condition_value() && !j.condition_value()) || (condition_value() && j.condition_value() && condition_value()->fast_equals(*j.condition_value()));
    }
    size_t parameter_hash() const override { return condition_value() ? condition_value()->hash_code() : 0; }
private:
    PlanningFields<Stored> fields_;
};
// An embedded-plan fixture, not a production ScalarSubquery/ListQuery.
class EmbeddedQuery final : public PlanExpression<Plan> {
private:
    using Local=std::tuple<PlanPtr,bool,ExprId,Expression::Children>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<EmbeddedQuery>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanPtr plan, bool deterministic = true, ExprId id = ExprId::new_expr_id()) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(std::move(plan),deterministic,id,Expression::Children{})))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    PlanPtr plan_value() const { return std::get<0>(values()); }
    bool deterministic_value() const { return std::get<1>(values()); }
    ExprId id_value() const { return std::get<2>(values()); }
    Expression::Children children_value() const { return std::get<3>(values()); }
public:
    EmbeddedQuery(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanExpression<Plan>(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanExpression<Plan>::Trace(v);fields_.Trace(v);}


    PlanPtr plan() const override { return plan_value(); }
    ExprId expr_id() const override { return id_value(); }
    PlanningChildrenView<const Expression> children() const override { return this->member_view(std::get<3>(fields_.get<0>())); }
    PlanningBorrow<const PlanExpression> with_new_plan(PlanPtr plan) const override { return make<EmbeddedQuery>(std::move(plan), deterministic_value(), id_value()); }
    bool deterministic() const override { return deterministic_value() && PlanExpression::deterministic(); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "EmbeddedQuery"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &q = dynamic_cast<const EmbeddedQuery &>(other);
        return deterministic_value() == q.deterministic_value() && id_value() == q.id_value() && plan_value()->fast_equals(*q.plan_value());
    }
    size_t parameter_hash() const override { return plan_value()->hash_code() ^ id_value().hash_code(); }
    Expression::Ptr copy_with_children(Expression::Children) const override { return make<EmbeddedQuery>(plan_value(), deterministic_value(), id_value()); }
    Expression::Ptr compute_canonicalized() const override { return make<EmbeddedQuery>(plan_value()->canonicalized(), deterministic_value(), ExprId(0)); }
private:
    PlanningFields<Stored> fields_;
};
class UnresolvedAllColumns final : public ReferenceAllColumns<Plan> {
private:
    using Local=std::tuple<Children>;
    using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;std::tuple<Stored> fields; };
    friend struct NodeFactory<UnresolvedAllColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child) {
        return {capture_origin(),std::tuple<Stored>(FieldCodec<Local>::store(access,Local(Children{std::move(child)})))};
    }
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    Children children_value() const { return std::get<0>(values()); }
public:
    UnresolvedAllColumns(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ReferenceAllColumns<Plan>(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ReferenceAllColumns<Plan>::Trace(v);fields_.Trace(v);child_reads_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override { ++child_reads_.get<0>(); return this->member_view(std::get<0>(fields_.get<0>())); }
    int child_reads() const { return child_reads_.get<0>(); }
    AttributeSet input_set() const override { return {}; }
    Attrs output() const override { throw std::runtime_error("output unresolved"); }
    std::string node_name() const override { return "UnresolvedAllColumns"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Exprs) const override { return make<UnresolvedAllColumns>(children()[0]); }
    Ptr copy_with_children(Children children) const override { return make<UnresolvedAllColumns>(children.at(0)); }
    bool same_parameters(const Plan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    PlanningFields<Stored> fields_;
    mutable PlanningFields<int> child_reads_{std::tuple<int>{0}};
};
Ptr relation(std::string source, AttributePtr a) { return make<Relation>(std::move(source), Attrs{std::move(a)}); }
Ptr project(AttributePtr a, Ptr child) { return make<Project>(Exprs{std::move(a)}, std::move(child)); }

class CacheFacts final : public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int,int,int,bool,bool,bool> fields;};friend struct NodeFactory<CacheFacts>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0,0,0,false,false,false}};}
public:
    CacheFacts(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    int &expressions()const{return fields_.get<0>();}int &output()const{return fields_.get<1>();}int &canonical()const{return fields_.get<2>();}
    bool &fail_expressions()const{return fields_.get<3>();}bool &fail_output()const{return fields_.get<4>();}bool &fail_canonical()const{return fields_.get<5>();}
private:mutable PlanningFields<int,int,int,bool,bool,bool> fields_;
};
// Observations are in the same managed graph as the actual QueryPlan caches.
class CacheProbe final : public Plan {
    struct GCArgs {PreparedOrigin origin;std::tuple<cppgc::Member<const Attribute>,cppgc::Member<const CacheFacts>,std::vector<cppgc::Member<const Plan>>> fields;};
    friend struct NodeFactory<CacheProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr field,PlanningBorrow<const CacheFacts> facts){return {capture_origin(),{access.member(field),access.member(facts),{}}};}
    AttributePtr field()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningBorrow<const CacheFacts> facts()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
public:
    CacheProbe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Plan(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children()const override{return this->member_view(fields_.get<2>());}
    Attrs output()const override{
        ++facts()->output();if(std::exchange(facts()->fail_output(),false))throw std::runtime_error("QueryPlan output retry");return {field()};
    }
    std::string node_name()const override{return "QueryPlanCacheProbe";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Exprs expression_arguments()const override{
        ++facts()->expressions();if(std::exchange(facts()->fail_expressions(),false))throw std::runtime_error("QueryPlan expressions retry");return {field()};
    }
    Ptr do_canonicalize()const override{
        ++facts()->canonical();if(std::exchange(facts()->fail_canonical(),false))throw std::runtime_error("QueryPlan canonical retry");return self();
    }
    Ptr copy_with_expressions(Exprs values)const override{return make<CacheProbe>(cast<const Attribute>(values.at(0)),facts());}
    Ptr copy_with_children(Children values)const override{check(values.empty(),"cache probe is a leaf");return make<CacheProbe>(field(),facts());}
    bool same_parameters(const Plan &other)const override{return field()->fast_equals(*static_cast<const CacheProbe &>(other).field());}
    size_t parameter_hash()const override{return field()->hash_code();}
private:PlanningFields<cppgc::Member<const Attribute>,cppgc::Member<const CacheFacts>,std::vector<cppgc::Member<const Plan>>> fields_;
};
void actual_query_plan_cache_contracts() {
    auto field = attr("cache_field", 701);
    // Every cache retains failure-retry behavior, including producer failure
    // reached indirectly through expressions/output on the original plan.
    for (int cache = 0; cache < 7; ++cache) {
        try {
            auto facts = make<CacheFacts>();
            auto plan = make<CacheProbe>(field, facts);
            check(facts->expressions() == 0 && facts->output() == 0 && facts->canonical() == 0,
                "QueryPlan construction does not compute any cache");
            if (cache == 0 || cache == 5) facts->fail_output() = true;
            else if (cache == 6) facts->fail_canonical() = true;
            else facts->fail_expressions() = true;
            Ptr read_plan=plan;
            auto read = [&] {
                switch (cache) {
                case 0: check(read_plan->output_set().size() == 1, "cached output set"); break;
                case 1: check(read_plan->references().size() == 1, "cached references"); break;
                case 2: check(read_plan->deterministic(), "cached determinism"); break;
                case 3: check(read_plan->expressions().size() == 1, "cached expressions"); break;
                case 4: check(read_plan->subqueries().empty(), "cached subquery collection"); break;
                case 5: check(read_plan->schema().fields.size() == 1, "cached schema"); break;
                case 6: check(read_plan->canonicalized()->is_canonicalized_plan(), "cached canonical marker"); break;
                }
            };
            rejects(read, cache == 0 || cache == 5 ? "output retry" : cache == 6 ? "canonical retry" : "expressions retry");
            read();
            const auto expressions = facts->expressions(), output = facts->output(), canonical = facts->canonical();
            read();
            check(facts->expressions() == expressions && facts->output() == output && facts->canonical() == canonical,
                "successful QueryPlan cache reads do not re-run the producer");
            read_plan=plan->clone();
            check(read_plan!=plan && !read_plan->is_canonicalized_plan(),"all seven clone cache slots start on an independent noncanonical node");
            read();
            check(cache==0 || cache==5 ? facts->output()>output : cache==6 ? facts->canonical()>canonical : facts->expressions()>expressions,
                "clone recomputes the selected actual QueryPlan cache instead of copying its successful slot");
        } catch(const std::exception &error) {
            throw std::runtime_error("QueryPlan cache slot "+std::to_string(cache)+": "+error.what());
        }
    }
    auto facts=make<CacheFacts>();auto plan=make<CacheProbe>(field,facts);
    auto first=plan->expressions(),second=plan->expressions();
    check(facts->expressions()==1 && first.to_vector()==second.to_vector(),"single-owner QueryPlan cache publishes the first successful expression value");
    auto first_canonical=plan->canonicalized(),second_canonical=plan->canonicalized();
    check(facts->canonical()==1 && first_canonical==second_canonical && first_canonical!=plan &&
        first_canonical->is_canonicalized_plan() && !plan->is_canonicalized_plan(),
        "single-owner transient cache publishes one independent canonical root");
    plan->schema();plan->subqueries();
    auto cloned=plan->clone();const auto before=facts->expressions();const auto before_output=facts->output();
    check(cloned!=plan && !cloned->is_canonicalized_plan(),"clone has independent identity and cleared canonical marker");
    cloned->expressions();check(facts->expressions()==before+1,"clone starts with an empty expression cache");
    cloned->schema();check(facts->output()==before_output+1,"clone starts with an empty schema cache");
    check(cloned->subqueries().empty(),"clone reconstructs its subquery cache");
}
void actual_query_plan_owner_concurrency(lemo::execution::PlanningHeapHost &host) {
    lemo::execution::PlanningRoot<const CacheFacts> facts;
    auto root=host.export_root([&](PlanningOwnerAccess &access){
        auto observed=make<CacheFacts>();facts=access.export_root(observed);
        return make<CacheProbe>(attr("concurrent",702),observed);
    });
    lemo::execution::PlanningRoot<const Plan> first,second;
    std::exception_ptr failure1,failure2;
    auto read=[&](auto &canonical,auto &failure){try{
        canonical=host.export_root([&](PlanningOwnerAccess &access){
            auto plan=access.borrow(root);check(plan->expressions().size()==1,"concurrent owner expression read");
            return plan->canonicalized();
        });
    }catch(...){failure=std::current_exception();}};
    std::thread one([&]{read(first,failure1);}),two([&]{read(second,failure2);});one.join();two.join();
    if(failure1)std::rethrow_exception(failure1);if(failure2)std::rethrow_exception(failure2);
    host.invoke([&](PlanningOwnerAccess &access){
        auto observed=access.borrow(facts);auto plan=access.borrow(root);
        check(observed->expressions()==1 && observed->canonical()==1 && access.borrow(first)==access.borrow(second) &&
            access.borrow(first)!=plan && access.borrow(first)->is_canonicalized_plan() && !plan->is_canonicalized_plan(),
            "competing caller requests publish one first-success cache and independent canonical root on the owner");
    });
}
void basic_contracts() {
    auto a = attr("a", 10), b = attr("b", 11);
    auto source = relation("t", a);
    auto p = project(a, source);
    check(source->references().empty() && p->references().contains(*a) && p->missing_input().empty(), "produced/input/references");
    check(p->output_set().contains(*a) && p->schema().fields.at(0).data_type == duckdb::LogicalType::INTEGER && p->schema().fields.at(0).nullable,
        "output/schema type and annotation");
    check(p->schema().data_type() == duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}}), "schema exposes native DuckDB STRUCT");
    auto missing = project(b, source);
    check(missing->missing_input().contains(*b) && missing->simple_string().at(0) == '!' && missing->tree_string().find("!Project") != std::string::npos,
        "missing input diagnostic dispatch");
    check(source->map_expressions([](const Expr &e) { return e->clone(); }) == source, "equal expression replacement preserves plan identity");
    Origin origin; origin.line = 3; origin.start_position = 4;
    auto with_origin = CurrentOrigin::with_origin(origin, [&] { return make<Filter>(a, source); });
    auto mapped = with_origin->map_expressions([](const Expr &) { return attr("b", 12); });
    // The replacement inherits the expression origin (a was built before the plan).
    check(mapped->expressions()[0]->origin().line == a->origin().line && mapped->origin().line == 3, "SPARK-23823 expression vs plan Origin");
    auto original = CurrentOrigin::with_origin(origin, [&] { return attr("c", 14); });
    auto mapped_origin = make<Filter>(original, source)->map_expressions([](const Expr &) { return attr("d", 15); });
    check(mapped_origin->expressions()[0]->origin().line == 3, "mapExpressions replacement Origin");
    int calls = 0;
    auto untouched = p->transform_all_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::OUTER_REFERENCE); },
        unknown_rule_id, [&](const Expr &) -> std::optional<Expr> { ++calls; return {}; });
    check(untouched == p && calls == 0 && p->tree_pattern_bits().contains_pattern(TreePattern::ATTRIBUTE_REFERENCE), "plan expression pattern propagation/pruning");
    PlanOperatorIds::get()->set(p,7);
    check(p->simple_string_with_node_id() == "Project (7)", "operator ID identity map");
    PlanOperatorIds::get()->clear();
    check(p->simple_string_with_node_id() == "Project (unknown)", "operator ID clear");
}
void subquery_contracts() {
    auto a = attr("a", 1);
    auto t1 = relation("t1", a), t2 = relation("t2", a), t3 = relation("t3", a), t4 = relation("t4", a), t5 = relation("t5", a);
    auto inner = make<Filter>(make<EmbeddedQuery>(t3), t2);
    auto left = make<Filter>(make<EmbeddedQuery>(inner), t1);
    auto right = make<Filter>(make<EmbeddedQuery>(t5), t4);
    Ptr root = make<Join>(left, right);
    auto count = [](const Ptr &p) -> std::optional<int> { if (dynamic_cast<const Relation *>(&*p)) return 1; return {}; };
    check(root->collect<int>(count).size() == 2 && root->collect_with_subqueries<int>(count).size() == 5, "ordinary traversal must skip embedded plans");
    check(root->subqueries_all().size() == 3 && left->inner_children().size() == 1, "nested subquery inventory");
    std::vector<std::string> down, up;
    root->transform_down_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> { down.push_back(p->node_name()); return {}; });
    root->transform_up_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> { up.push_back(p->node_name()); return {}; });
    check(down.size() == 9 && up.size() == 9 && down.front() == "LeftOuterJoin" && up.back() == "LeftOuterJoin", "subquery pre/postorder");
    int ordinary = 0, all = 0;
    root->transform_all_expressions([&](const Expr &e) -> std::optional<Expr> { if (dynamic_cast<const AttributeReference *>(&*e)) ++ordinary; return {}; });
    root->transform_all_expressions_with_subqueries([&](const Expr &e) -> std::optional<Expr> { if (dynamic_cast<const AttributeReference *>(&*e)) ++all; return {}; });
    check(ordinary == 2 && all == 5, "all expressions subquery boundary");
    auto nondeterministic = make<Filter>(make<EmbeddedQuery>(t3, false), t2);
    check(root->deterministic() && !nondeterministic->deterministic(), "SPARK-37199 determinism including embedded plans");
    auto nested_nondeterministic = make<EmbeddedQuery>(nondeterministic);
    check(!nested_nondeterministic->deterministic(), "PlanExpression determinism from plan");
    auto filtered = root->transform_up_with_subqueries_and_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::ATTRIBUTE_REFERENCE);
    }, unknown_rule_id, [](const Ptr &p) -> std::optional<Ptr> { return p; });
    check(filtered == root, "subquery pruning no-op identity");
}
void output_rewrite_contracts() {
    auto a = attr("a", 1, false), b = attr("b", 2, false);
    auto left = project(a, relation("left", a)), right = project(b, relation("right", b));
    auto join = make<Join>(left, right);
    auto nullable_b = b->with_nullability(true)->with_name("parent_name");
    auto metadata = MetadataBuilder().put("scope", std::string("parent")).build();
    nullable_b = nullable_b->with_metadata(metadata)->with_qualifier({"parent"});
    Ptr root = project(nullable_b, join);
    auto changed = root->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Project *>(&*p)) return {};
        Exprs list; Plan::AttrMapping mapping;
        for (const auto &e : p->expressions()) {
            const auto &ne = dynamic_cast<const NamedExpression &>(*e);
            auto replacement = make<Alias>(e, ne.name());
            list.push_back(replacement); mapping.emplace_back(ne.to_attribute(), replacement->to_attribute());
        }
        return std::make_pair(make<Project>(std::move(list), p->children()[0]), std::move(mapping));
    });
    const auto parent_alias_expressions = changed->expressions();
    const auto &parent_alias = dynamic_cast<const Alias &>(*parent_alias_expressions[0]);
    const auto &parent_ref = dynamic_cast<const AttributeReference &>(*parent_alias.child());
    check(parent_ref.nullable() && parent_ref.name() == "parent_name" && parent_ref.metadata() == metadata && parent_ref.qualifier() == std::vector<std::string>{"parent"},
        "SPARK-38347 nullable/name/metadata/qualifier remain at parent");
    check(changed->missing_input().empty() && changed->children()[0]->children()[1]->missing_input().empty(), "consecutive project mappings must remain valid");
    Ptr consecutive = project(a, project(a, project(a, relation("base", a))));
    auto rewritten = consecutive->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Project *>(&*p)) return {};
        const auto old = p->output().at(0);
        auto next = make<Alias>(p->expressions()[0], old->name());
        return std::make_pair(make<Project>(Exprs{next}, p->children()[0]), Plan::AttrMapping{{old, next->to_attribute()}});
    });
    rewritten->foreach([](const Ptr &p) { check(p->missing_input().empty(), "SPARK-33035 consecutive attribute transfers"); });
    Ptr merge = make<Project>(Exprs{a, b}, make<Relation>("merge", Attrs{a, b}));
    auto target = attr("shared", 500);
    auto merged = merge->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (dynamic_cast<const Relation *>(&*p)) return std::make_pair(relation("merged", target), Plan::AttrMapping{{a, target}, {b, target}});
        return {};
    });
    check(merged->missing_input().empty() && merged->references().size() == 1, "two old attributes mapped to one target must both propagate");
    auto new_type = attr("replacement", 80, false, duckdb::LogicalType::BIGINT);
    auto direct = root->rewrite_attrs(AttributeMap<AttributePtr>({{b, new_type}}));
    const auto rewritten_ref_expressions = direct->expressions();
    const auto &rewritten_ref = dynamic_cast<const AttributeReference &>(*rewritten_ref_expressions[0]);
    check(rewritten_ref.expr_id() == ExprId(80) && rewritten_ref.data_type() == duckdb::LogicalType::BIGINT && rewritten_ref.nullable(), "type and ID propagate without nullable");
    auto local = attr("local", 3);
    auto subquery = make<Filter>(make<OuterReference>(b), relation("inner", local));
    auto with_subquery = make<Filter>(make<EmbeddedQuery>(subquery), relation("outer", b));
    auto updated = with_subquery->rewrite_attrs(AttributeMap<AttributePtr>({{b, new_type}}));
    const auto pe_expressions = updated->expressions();
    const auto &pe = dynamic_cast<const EmbeddedQuery &>(*pe_expressions[0]);
    const auto outer_ref_expressions = pe.plan()->expressions();
    const auto &outer_ref = dynamic_cast<const OuterReference &>(*outer_ref_expressions[0]);
    check(outer_ref.expr_id() == ExprId(80) && pe.plan()->children()[0]->output().at(0)->expr_id() == local->expr_id(), "rewrite only subquery outer references");
    auto clash_left = relation("cl", a), clash_right = relation("cr", a);
    Ptr clash = make<Join>(clash_left, clash_right, a);
    rejects([&] { clash->transform_up_with_new_output([](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (!dynamic_cast<const Relation *>(&*p)) return {};
        auto previous = p->output().at(0);
        auto next = cast<const Attribute>(previous->new_instance());
        return std::make_pair(relation("changed", next), Plan::AttrMapping{{previous, next}});
    }); }, "duplicate rewrite attributes");
    check(root->transform_up_with_new_output([](const Ptr &) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        throw std::runtime_error("must be skipped");
    }, [](const Ptr &) { return true; }) == root, "skip condition stops subtree");
    auto unresolved = make<UnresolvedAllColumns>(relation("unresolved_child", a));
    const auto cold_reads = unresolved->child_reads();
    check(unresolved->references() == AttributeSet(a) && unresolved->input_set().empty() && unresolved->child_reads() > cold_reads,
        "ReferenceAllColumns reads child outputSet directly, independently of an overridden inputSet");
    const auto cached_reads = unresolved->child_reads();
    check(unresolved->references() == AttributeSet(a) && unresolved->child_reads() == cached_reads,
        "ReferenceAllColumns is a lazy value and does not traverse children again after initialization");
    check(unresolved->transform_up_with_new_output([](const Ptr &) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> { return {}; }) == unresolved,
        "empty mappings must not query unresolved output");
    auto transformed_unresolved = unresolved->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (dynamic_cast<const Relation *>(&*p)) return std::make_pair(relation("new_child", b), Plan::AttrMapping{{a, b}});
        return {};
    }, [](const Ptr &) { return false; }, [](const Ptr &p) { return !dynamic_cast<const UnresolvedAllColumns *>(&*p); });
    check(transformed_unresolved->children()[0]->output().at(0)->expr_id() == b->expr_id(), "ReferenceAllColumns and canGetOutput=false");
    check(transformed_unresolved->references() == AttributeSet(b), "a rebuilt ReferenceAllColumns node has a fresh lazy reference cache");
}
void canonicalization_contracts() {
    auto a = attr("A", 91), b = attr("b", 81);
    auto t1 = relation("same_source", a), t2 = relation("same_source", b), t3 = relation("other_source", b);
    auto p1 = make<Project>(Exprs{make<Alias>(a, "left_name")}, t1);
    auto p2 = make<Project>(Exprs{make<Alias>(b, "right_name")}, t2);
    check(!p1->fast_equals(*p2) && p1->same_result(*p2) && p1->semantic_hash() == p2->semantic_hash(), "canonical plans normalize cosmetic names/IDs");
    check(!p1->same_result(*make<Project>(Exprs{b}, t3)), "canonicalization must retain source identity");
    check(!p1->is_canonicalized_plan() && p1->canonicalized()->is_canonicalized_plan() && p1->canonicalized() == p1->canonicalized(), "canonical marker/cache");
    auto empty = make<Relation>("zero_columns", Attrs{});
    check(empty->canonicalized() != empty && !empty->is_canonicalized_plan(), "unchanged canonical root must still be copied");
    auto normalized = Plan::normalize_expressions(a, Attrs{b, a, a});
    check(dynamic_cast<const AttributeReference &>(*normalized).expr_id() == ExprId(1), "normalization picks first duplicate ordinal");
    auto foreign = attr("foreign", 101);
    check(dynamic_cast<const AttributeReference &>(*Plan::normalize_expressions(foreign, Attrs{a})).expr_id() == foreign->expr_id(), "unknown attributes must not get invented ordinal");
    const auto first_input = make<Relation>("paired_source", Attrs{a, b});
    const auto a_peer = attr("renamed_first", 301), b_peer = attr("renamed_second", 302);
    const auto second_input = make<Relation>("paired_source", Attrs{a_peer, b_peer});
    const auto original = make<Project>(Exprs{a, b}, first_input);
    const auto renamed = make<Project>(Exprs{a_peer, b_peer}, second_input);
    const auto swapped = make<Project>(Exprs{b_peer, a_peer}, second_input);
    check(original->same_result(*renamed) && original->semantic_hash()==renamed->semantic_hash(),
        "cache comparison ignores input names and IDs when output positions match");
    check(!original->same_result(*swapped),
        "cache comparison distinguishes swapped output positions even when their types match");
}
void lazy_contracts() {
    int attempts = 0;
    BestEffortLazyVal<int> retry([&]() -> std::shared_ptr<const int> { if (++attempts == 1) throw std::runtime_error("retry"); return std::make_shared<const int>(42); });
    rejects([&] { retry.get(); }, "retry");
    const auto recovered=retry.get();
    check(recovered && *recovered == 42 && attempts == 2 && retry.get() == retry.get(), "lazy exception retry/publication");
    BestEffortLazyVal<int> null([] { return std::shared_ptr<const int>{}; });
    rejects([&] { null.get(); }, "cannot return null");
    std::mutex mutex; std::condition_variable ready; int entered = 0;
    auto producer = [&] {
        std::unique_lock<std::mutex> lock(mutex);
        ++entered; ready.notify_all();
        if (!ready.wait_for(lock, std::chrono::seconds(10), [&] { return entered >= 2; })) throw std::runtime_error("compute held an initialization lock");
        return std::make_shared<const int>(entered);
    };
    const auto exercise = [&](auto &lazy) {
        std::shared_ptr<const int> first, second;
        std::exception_ptr failure1, failure2;
        std::thread one([&] { try { first = lazy.get(); } catch (...) { failure1 = std::current_exception(); } });
        std::thread two([&] { try { second = lazy.get(); } catch (...) { failure2 = std::current_exception(); } });
        one.join(); two.join();
        if (failure1) std::rethrow_exception(failure1);
        if (failure2) std::rethrow_exception(failure2);
        check(entered == 2 && first && second && *first==2 && *second==2 && first == second, "concurrent compute must publish one object");
    };
    BestEffortLazyVal<int> concurrent(producer);
    exercise(concurrent);
    entered = 0;
    TransientBestEffortLazyVal<int> transient(producer);
    exercise(transient);
    auto payload = std::make_shared<int>(7);
    std::weak_ptr<int> weak = payload;
    BestEffortLazyVal<int> releases([payload] { return std::make_shared<const int>(*payload); });
    payload.reset(); releases.get();
    check(weak.expired(), "BestEffortLazyVal must release compute closure after success");
    payload = std::make_shared<int>(8); weak = payload;
    {
        TransientBestEffortLazyVal<int> retains([payload] { return std::make_shared<const int>(*payload); });
        payload.reset(); retains.get();
        check(!weak.expired(), "TransientBestEffortLazyVal must retain compute definition");
    }
    check(weak.expired(), "transient closure must be released with its owner");
}
void expression_field_contracts() {
    Expr a = attr("a", 10), b = attr("b", 11), c = attr("c", 12);
    std::vector<std::optional<Expr>> nested{a, std::nullopt, b};
    std::map<std::string, Expr> opaque{{"not_an_argument", c}};
    auto arguments = collect_expression_arguments(nested, opaque, duckdb::LogicalType::INTEGER);
    check(arguments == Exprs{a, b}, "Product adaptation must traverse option/sequences but exclude maps/types");
    Exprs replacement{c, a};
    ExpressionFieldRewriter rewriter(replacement);
    auto rewritten = rewriter.rewrite(nested);
    auto same_map = rewriter.rewrite(opaque);
    rewriter.require_consumed();
    check(rewritten.size() == 3 && rewritten[0] == c && !rewritten[1] && rewritten[2] == a && same_map == opaque,
        "nested expression field shape/opaque preservation");
    rejects([&] { ExpressionFieldRewriter too_many(replacement); too_many.require_consumed(); }, "unused");
}
} // namespace

TEST(CatalystQueryPlan, BasicContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { basic_contracts(); });
}

TEST(CatalystQueryPlan, SubqueryContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subquery_contracts(); });
}

TEST(CatalystQueryPlan, OutputRewriteContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { output_rewrite_contracts(); });
}

TEST(CatalystQueryPlan, CanonicalizationContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { canonicalization_contracts(); });
}

TEST(CatalystQueryPlan, ActualQueryPlanCacheContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { actual_query_plan_cache_contracts(); });
}

TEST(CatalystQueryPlan, ExpressionFieldContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { expression_field_contracts(); });
}

TEST(CatalystQueryPlan, ActualQueryPlanOwnerConcurrency) {
    lemo::execution::PlanningHeapHost host;
    actual_query_plan_owner_concurrency(host);
}

TEST(CatalystQueryPlan, LazyContracts) {
    lazy_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
