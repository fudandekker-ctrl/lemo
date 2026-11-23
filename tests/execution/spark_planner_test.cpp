#include "cspark/execution/spark_planner.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;
using LP=c::LogicalPlan::Ptr;using PP=e::SparkPlan::Ptr;using Candidates=std::vector<PP>;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected planning rejection");}
class Physical final:public e::SparkPlan {
public:
    Physical(std::string name,Children children={},Attributes output={}):name_(std::move(name)),children_(std::move(children)),output_(std::move(output)){}
    const Children&children()const override{return children_;}
    Attributes output()const override{return output_;}
    std::string node_name()const override{return name_;}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Physical>(name_,children,output_);}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixture has no expression fields");return copy_with_children(children_);}
    bool same_parameters(const e::SparkPlan&p)const override{return name_==static_cast<const Physical&>(p).name_;}
    size_t parameter_hash()const override{return std::hash<std::string>{}(name_);}
    BatchRDDPtr do_execute()const override{throw std::logic_error("no native execution provider in planner fixture");}
private:std::string name_;Children children_;Attributes output_;
};
class Strategy final:public e::SparkStrategy {
public:
    using Apply=std::function<Candidates(const Strategy&,const LP&)>;
    explicit Strategy(Apply f):f_(std::move(f)){}
    Candidates apply(const LP&p)const override{return f_(*this,p);}
    PP defer(const LP&p)const{return plan_later(p);}
private:Apply f_;
};
class Planner final:public e::SparkPlanner {
public:
    std::vector<StrategyPtr> configured;
    std::vector<StrategyPtr>strategies()const override{return configured;}
    Placeholders placeholders(const PP&p)const{return collect_placeholders(p);}
};
void source_nodes() {
    static_assert(std::is_abstract_v<e::SparkPlanner>);
    auto one=std::make_shared<c::OneRowRelation>();auto output=std::make_shared<c::Alias>(c::Literal::true_literal(),"a");auto a=output->to_attribute();auto logical=std::make_shared<c::Project>(c::Project::ProjectList{output},one);
    auto answer=std::make_shared<c::ReturnAnswer>(logical);
    check(answer->children()[0]==logical && answer->output()[0]->fast_equals(*a) && answer->max_rows()==logical->max_rows(),"ReturnAnswer delegates source output and maxRows");
    check(answer->expressions().empty() && answer->clone()->fast_equals(*answer) && answer->output_ordering().empty(),"ReturnAnswer is a real unary LP without invented ordering");
    auto later=std::make_shared<e::PlanLater>(logical),same=std::make_shared<e::PlanLater>(logical);
    check(later->children().empty() && later->plan()==logical && later->output()[0]->fast_equals(*a) && later->produced_attributes().contains(*a),"PlanLater is physical leaf with logical Product field");
    check(later!=same && later->fast_equals(*same) && later->hash_code()==same->hash_code(),"placeholder identity distinct from case class equality");
    auto clone=std::dynamic_pointer_cast<const e::PlanLater>(later->clone());check(clone && clone->plan()==logical && clone->id()!=later->id(),"copy preserves logical field and refreshes physical lifecycle");
    rejects([&]{later->execute();});rejects([&]{later->execute_columnar();});rejects([&]{later->execute_broadcast<int>();});rejects([&]{std::make_shared<e::PlanLater>(LP{});});
    auto planner=std::make_shared<Planner>();auto pair=std::make_shared<Physical>("pair",Candidates{later,same,later});
    auto placeholders=planner->placeholders(pair);
    check(placeholders.size()==3 && placeholders[0].first==later && placeholders[1].first==same && placeholders[2].first==later && placeholders[0].second==logical,"source collect preserves occurrence order, identities and duplicate pairs");
    check(planner->placeholders(later).size()==1 && later->subqueries().empty(),"root placeholder collected, logical Product field not a PlanExpression");
}
void recursive_planning_and_links() {
    auto one=std::make_shared<c::OneRowRelation>();auto filter=std::make_shared<c::Filter>(c::Literal::true_literal(),one);
    auto project=std::make_shared<c::Project>(c::Project::ProjectList{},filter);auto answer=std::make_shared<c::ReturnAnswer>(project);
    auto planner=std::make_shared<Planner>();std::vector<LP> visits;PP produced_leaf;
    planner->configured={std::make_shared<Strategy>([&](const Strategy&s,const LP&p)->Candidates {
        visits.push_back(p);
        if(auto root=std::dynamic_pointer_cast<const c::ReturnAnswer>(p))return {s.defer(root->child())};
        if(auto projection=std::dynamic_pointer_cast<const c::Project>(p))return {std::make_shared<Physical>("projection",Candidates{s.defer(projection->child())})};
        if(auto predicate=std::dynamic_pointer_cast<const c::Filter>(p))return {std::make_shared<Physical>("filter",Candidates{s.defer(predicate->child())})};
        if(p==one){produced_leaf=std::make_shared<Physical>("one");return {produced_leaf};}return {};
    })};
    auto plans=planner->plan(answer);
    check(visits==std::vector<LP>({answer,project,filter,one}) && produced_leaf && !produced_leaf->logical_link(),"source availability checks recurse but logical link map waits for next");
    check(plans.has_next() && !produced_leaf->logical_link(),"hasNext does not tag lazy candidates");
    auto physical=plans.next();check(!plans.has_next() && planner->placeholders(physical).empty(),"real SparkPlanner expands every placeholder");
    check(physical->logical_link()==project && physical->children()[0]->logical_link()==filter && physical->children()[0]->children()[0]->logical_link()==one,"ReturnAnswer tags inner root; child direct logical boundaries survive ancestor tagging");
    check(physical->node_name()=="projection" && physical->children()[0]->node_name()=="filter", "same source physical structure retained");
    auto linked=physical->clone();check(linked->logical_link()==project,"ordinary copy retains assigned logical links");
    check(physical->output_partitioning()->num_partitions()==0,"planner does not invent single output partition");
}
void candidates_errors_and_lifetime() {
    auto one=std::make_shared<c::OneRowRelation>();auto logical=std::make_shared<c::Project>(c::Project::ProjectList{},one);
    auto planner=std::make_shared<Planner>();int late_calls=0;
    auto first=std::make_shared<Physical>("first"),second=std::make_shared<Physical>("second");
    planner->configured={std::make_shared<Strategy>([&](const Strategy&,const LP&)->Candidates{return {first};}),std::make_shared<Strategy>([&](const Strategy&,const LP&)->Candidates{++late_calls;return {second};})};
    auto plans=planner->plan(one);check(!first->logical_link() && late_calls==0,"prunePlans returns source iterator without eager strategy scan or link writes");
    check(plans.next()==first && first->logical_link()==one && late_calls==0,"first candidate preserves identity and tags on consumption");
    check(plans.next()==second && late_calls==1 && second->logical_link()==one && !plans.has_next(),"later strategy remains available in fixed order");
    auto unplannable=std::make_shared<Planner>();unplannable->configured={std::make_shared<Strategy>([&](const Strategy&s,const LP&p)->Candidates {return p==logical?Candidates{s.defer(one),std::make_shared<Physical>("fallback")}:Candidates{};})};
    rejects([&]{unplannable->plan(logical);});
    auto empty=std::make_shared<Planner>();rejects([&]{empty->plan(one);});
    auto error=std::make_shared<Planner>();error->configured={std::make_shared<Strategy>([](const Strategy&,const LP&)->Candidates{throw std::runtime_error("strategy failure");})};rejects([&]{error->plan(one);});
    auto owned=std::make_shared<Planner>();owned->configured={std::make_shared<Strategy>([](const Strategy&,const LP&)->Candidates{return {std::make_shared<Physical>("owned")};})};std::weak_ptr<Planner> weak=owned;
    {auto cursor=owned->plan(one);owned.reset();check(!weak.expired() && cursor.next()->logical_link()==one,"source cursor keeps concrete planner alive");check(!cursor.has_next(),"cursor exhausted");}
    check(weak.expired(),"no planner retention after candidate cursor is released");
}
}
int main(){try{source_nodes();recursive_planning_and_links();candidates_errors_and_lifetime();std::cout<<"SparkPlanner source placeholder and logical-link contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
