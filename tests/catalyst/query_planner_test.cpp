#include "cspark/catalyst/planning/query_planner.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;using Logical=c::LogicalPlan::Ptr;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
// TreeNode-only physical fixture for the same generic constraint as Spark's
// QueryPlanner. This is not a second production PhysicalPlan representation.
class Physical final : public c::TreeNode<Physical> {
public:
    Physical(std::string label,Children children={},Logical logical={},std::shared_ptr<int> copies={}):label_(std::move(label)),children_(std::move(children)),logical_(std::move(logical)),copies_(std::move(copies)) {}
    const Children &children() const override {return children_;}
    const std::string &label() const {return label_;}
    const Logical &logical() const {return logical_;}
    std::vector<AnyPtr> inner_children() const override {return logical_?std::vector<AnyPtr>{logical_}:std::vector<AnyPtr>{};}
    std::string node_name() const override {return label_;}
    std::string arg_string(size_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    bool same_parameters(const Physical &other) const override {return label_==other.label_ && bool(logical_)==bool(other.logical_) && (!logical_ || logical_->fast_equals(*other.logical_));}
    size_t parameter_hash() const override {return std::hash<std::string>{}(label_);}
    Ptr copy_with_children(Children children) const override {if (copies_ && *copies_<0) throw std::runtime_error("physical rebuild failure");if (copies_) ++*copies_;return std::make_shared<Physical>(label_,std::move(children),logical_,copies_);}
private:const std::string label_;const Children children_;const Logical logical_;const std::shared_ptr<int> copies_;
};
using P=Physical::Ptr;using Candidates=std::vector<P>;
P leaf(std::string label) {return std::make_shared<Physical>(std::move(label));}
class Strategy final : public c::GenericStrategy<Physical> {
public:
    using Function=std::function<Candidates(const Strategy &,const Logical &)>;
    explicit Strategy(Function function):function_(std::move(function)) {}
    Candidates apply(const Logical &logical) const override {return function_(*this,logical);}
    P defer(const Logical &logical) const {return plan_later(logical);}
protected:
    P plan_later(const Logical &logical) const override {return std::make_shared<Physical>("PlanLater",Candidates{},logical);}
private:const Function function_;
};
class Planner final : public c::QueryPlanner<Physical> {
public:
    std::vector<StrategyPtr> configured;
    std::function<Placeholders(const P &)> collector;
    std::function<Plans(Plans)> pruner;
    std::shared_ptr<int> deaths;
    mutable int strategy_lists=0,collections=0,prunes=0,plan_calls=0;
    ~Planner() override {if (deaths) ++*deaths;}
    std::vector<StrategyPtr> strategies() const override {++strategy_lists;return configured;}
    Plans plan(const Logical &logical) const override {++plan_calls;return c::QueryPlanner<Physical>::plan(logical);}
protected:
    Placeholders collect_placeholders(const P &candidate) const override {
        ++collections;if (collector) return collector(candidate);
        Placeholders result;candidate->foreach([&](const P &p) {if (p->logical()) result.emplace_back(p,p->logical());});return result;
    }
    Plans prune_plans(Plans plans) const override {++prunes;return pruner?pruner(std::move(plans)):plans;}
};
void iterators() {
    int probes=0;auto iterator=c::Iterator<int>([&]()->std::optional<int> {++probes;if (probes<=2) return probes;return {};});
    auto copy=iterator;
    check(probes==0 && iterator.has_next() && iterator.has_next() && probes==1,"iterator construction is lazy and repeated hasNext buffers once");
    check(copy.next()==1 && iterator.next()==2 && probes==2,"copies consume the same cursor without replay");
    check(!copy.has_next() && !iterator.has_next() && probes==3,"end is stable without probing again");rejects([&] {iterator.next();},"empty Iterator");
    int mappings=0;auto delayed=c::Iterator<int>::from_values({1}).map<int>([&](int value) {++mappings;return value+1;});
    check(delayed.has_next() && delayed.has_next() && mappings==0,"map.hasNext does not execute mapping callback");check(delayed.next()==2 && mappings==1,"map callback executes at next only");
    auto throwing=c::Iterator<int>::from_values({1}).map<int>([](int)->int {throw std::runtime_error("delayed map failure");});
    check(throwing.has_next(),"mapping exception remains deferred during availability check");rejects([&] {throwing.next();},"delayed map failure");
    auto shared=c::Iterator<int>::from_values({7,8});auto product=c::Iterator<int>::from_values({1,2}).flat_map<int>([shared](int prefix) {return shared.map<int>([prefix](int suffix) {return 10*prefix+suffix;});});
    check(product.next()==17 && product.next()==18 && !product.has_next(),"reusing a child cursor is not a cartesian product");
    auto token=std::make_shared<int>(1);std::weak_ptr<int> weak=token;
    auto owned=c::Iterator<int>([owner=std::move(token),done=false]() mutable->std::optional<int> {if (done) return {};done=true;return *owner;});
    check(owned.next()==1 && !weak.expired(),"producer retains captured owner while live");check(!owned.has_next() && weak.expired(),"exhausted cursor releases producer ownership");
}
void candidate_order_and_pruning() {
    auto logical=std::make_shared<c::OneRowRelation>();auto planner=std::make_shared<Planner>();auto calls=std::make_shared<std::vector<int>>();
    planner->configured={std::make_shared<Strategy>([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(0);return {};}),std::make_shared<Strategy>([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(1);return {leaf("first"),leaf("second")};}),std::make_shared<Strategy>([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(2);return {leaf("third")};})};
    auto plans=planner->plan(logical);
    check(*calls==std::vector<int>({0,1}) && planner->collections==1 && planner->prunes==1,"assert(hasNext) visits only the first retained candidate, strategies in order");
    check(plans.has_next() && plans.next()->label()=="first" && planner->collections==1,"prefetched first plan is not lost or recomputed");
    check(plans.next()->label()=="second" && *calls==std::vector<int>({0,1}),"strict strategy sequence is consumed before later strategies");
    check(plans.next()->label()=="third" && !plans.has_next() && *calls==std::vector<int>({0,1,2}),"later strategy remains lazy until earlier candidates are exhausted");
    auto pruned=std::make_shared<Planner>();pruned->configured={std::make_shared<Strategy>([](const Strategy &,const Logical &)->Candidates {return {leaf("bad"),leaf("good")};})};
    pruned->pruner=[](Planner::Plans input) {return Planner::Plans([input]() mutable->std::optional<P> {while (input.has_next()) {auto p=input.next();if (p->label()!="bad") return p;}return {};});};
    auto good=pruned->plan(logical);check(good.next()->label()=="good" && !good.has_next(),"pruning hook controls candidates after expansion");
    auto all_pruned=std::make_shared<Planner>();int apply_calls=0;all_pruned->configured={std::make_shared<Strategy>([&](const Strategy &,const Logical &)->Candidates {++apply_calls;return {leaf("unused")};})};
    all_pruned->pruner=[](Planner::Plans) {return Planner::Plans::empty_iterator();};
    rejects([&] {all_pruned->plan(logical);},"No plan for");check(apply_calls==0,"empty pruner can reject without consuming candidate input");
    auto empty=std::make_shared<Planner>();rejects([&] {empty->plan(logical);},"No plan for");
    auto failing=std::make_shared<Planner>();failing->configured={std::make_shared<Strategy>([](const Strategy &,const Logical &)->Candidates {throw std::runtime_error("strategy failure");})};
    rejects([&] {failing->plan(logical);},"strategy failure");
}
void placeholder_consumption() {
    auto one=std::make_shared<c::OneRowRelation>();auto left=std::make_shared<c::Project>(c::Project::ProjectList{},one);auto right=std::make_shared<c::Filter>(c::Literal::true_literal(),one);auto root=std::make_shared<c::Union>(left,right);
    auto planner=std::make_shared<Planner>();planner->configured={std::make_shared<Strategy>([=](const Strategy &s,const Logical &logical)->Candidates {
        if (logical==root) return {std::make_shared<Physical>("Pair",Candidates{s.defer(left),s.defer(right)})};
        if (logical==left) return {leaf("A1"),leaf("A2")};if (logical==right) return {leaf("B1"),leaf("B2")};return {};
    })};
    auto plans=planner->plan(root);check(planner->plan_calls==3,"all placeholder child cursors are created during the source fold");
    auto first=plans.next(),second=plans.next();check(first->children()[0]->label()=="A1" && first->children()[1]->label()=="B1" && second->children()[0]->label()=="A1" && second->children()[1]->label()=="B2" && !plans.has_next(),"fixed source single-pass childPlans yields no replay/cartesian A2 alternatives");
    auto deferred=std::make_shared<Planner>();auto copies=std::make_shared<int>(0);
    deferred->configured={std::make_shared<Strategy>([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{std::make_shared<Physical>("Wrapper",Candidates{s.defer(left)},Logical{},copies)}:Candidates{leaf("deferred child")};})};
    auto deferred_plans=deferred->plan(root);check(*copies==0 && deferred_plans.has_next() && *copies==0,"plan/assert/hasNext does not prematurely construct final mapped physical candidate");
    check(deferred_plans.next()->children()[0]->label()=="deferred child" && *copies==1,"placeholder transform executes when the caller consumes the candidate");
    auto failure=std::make_shared<Planner>();auto failure_copies=std::make_shared<int>(-1);
    failure->configured={std::make_shared<Strategy>([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{std::make_shared<Physical>("Wrapper",Candidates{s.defer(left)},Logical{},failure_copies)}:Candidates{leaf("child")};})};
    auto failure_plans=failure->plan(root);check(failure_plans.has_next(),"source availability check does not trigger physical rebuild failure");rejects([&] {failure_plans.next();},"physical rebuild failure");
    auto p1=std::make_shared<Physical>("PlanLater",Candidates{},left),p2=std::make_shared<Physical>("PlanLater",Candidates{},left);check(p1!=p2 && p1->fast_equals(*p2),"distinct but structurally equal placeholder fixture");
    auto identity=std::make_shared<Planner>();identity->configured={std::make_shared<Strategy>([=](const Strategy &,const Logical &logical)->Candidates {return logical==root?Candidates{std::make_shared<Physical>("Pair",Candidates{p1,p2})}:Candidates{leaf("replacement")};})};
    identity->collector=[=](const P &candidate)->Planner::Placeholders {return candidate->label()=="Pair"?Planner::Placeholders{{p1,left}}:Planner::Placeholders{};};
    auto replaced=identity->plan(root).next();check(replaced->children()[0]->label()=="replacement" && replaced->children()[1]==p2,"replacement uses pointer identity, never fastEquals or canonical equality");
    auto root_later=std::make_shared<Planner>();root_later->configured={std::make_shared<Strategy>([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{s.defer(left)}:Candidates{leaf("root replacement")};})};
    check(root_later->plan(root).next()->label()=="root replacement","placeholder can be the entire physical candidate");
    auto repeated=std::make_shared<Planner>();repeated->configured={std::make_shared<Strategy>([=](const Strategy &,const Logical &logical)->Candidates {return logical==root?Candidates{std::make_shared<Physical>("Pair",Candidates{p1,p1})}:Candidates{leaf("shared replacement")};})};
    auto result=repeated->plan(root).next();check(result->children()[0]->label()=="shared replacement" && result->children()[1]->label()=="shared replacement" && repeated->plan_calls==3,"ordinary collection preserves duplicate placeholder occurrences; identity replacement reaches all equal pointers");
    auto unplannable=std::make_shared<Planner>();unplannable->configured={std::make_shared<Strategy>([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{s.defer(left),leaf("later fallback")}:Candidates{};})};
    rejects([&] {unplannable->plan(root);},"No plan for");
}
void planner_lifetime() {
    auto logical=std::make_shared<c::OneRowRelation>();auto deaths=std::make_shared<int>(0);auto planner=std::make_shared<Planner>();planner->deaths=deaths;
    planner->configured={std::make_shared<Strategy>([](const Strategy &,const Logical &)->Candidates {return {leaf("one"),leaf("two")};})};
    std::weak_ptr<Planner> weak=planner;auto plans=planner->plan(logical);planner.reset();
    check(!weak.expired() && plans.next()->label()=="one" && plans.next()->label()=="two","lazy plan cursor owns planner through later expansion");
    check(!plans.has_next() && weak.expired() && *deaths==1,"exhaustion releases planner without a closure cycle");
    auto abandoned=std::make_shared<Planner>();auto abandoned_deaths=std::make_shared<int>(0);abandoned->deaths=abandoned_deaths;
    abandoned->configured={std::make_shared<Strategy>([](const Strategy &,const Logical &)->Candidates {return {leaf("first"),leaf("never requested")};})};
    std::weak_ptr<Planner> abandoned_weak=abandoned;
    {auto pending=abandoned->plan(logical);abandoned.reset();check(!abandoned_weak.expired(),"partially consumed cursor owns planner");}
    check(abandoned_weak.expired() && *abandoned_deaths==1,"discarding cursor releases planner without needing to enumerate remaining alternatives");
    Planner stack;bool rejected=false;try {stack.plan(logical);}catch (const std::bad_weak_ptr &) {rejected=true;}check(rejected,"planning requires shared ownership rather than a dangling stack capture");
}
}
int main() {try {iterators();candidate_order_and_pruning();placeholder_consumption();planner_lifetime();std::cout<<"GenericStrategy/QueryPlanner iterator and placeholder contracts passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
