#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/planning/query_planner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <atomic>
#include <limits>
namespace lemo::test { struct PlannerCounter { std::shared_ptr<int> value; }; }
namespace lemo::catalyst {
template<> struct NativeQualification<lemo::test::PlannerCounter> {
    // This test-only fact is produced by the fixture's primitive counters;
    // preserve the same observed counter while consuming the prepared value.
    static lemo::test::PlannerCounter prepare(lemo::test::PlannerCounter value) { return value; }
    static void validate(const lemo::test::PlannerCounter &) {} // Exact primitive-only test fact.
};
}
namespace {
namespace c=lemo::catalyst;using Logical=c::LogicalPlan::Ptr;
using c::PlanningOwnerAccess;using c::CurrentAccess;using c::PlanningBorrow;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
class Physical final : public c::TreeNode<Physical> {
    friend struct c::NodeFactory<Physical>;
    using Members=std::vector<cppgc::Member<const Physical>>;
    using Counter=c::QualifiedNative<lemo::test::PlannerCounter>;
    using Values=std::tuple<std::string,Members,cppgc::Member<const c::LogicalPlan>,Counter>;
    struct GCArgs {PreparedOrigin origin;Values fields;};
    struct Prepared {GCArgs args;};
    static Prepared prepare(PlanningOwnerAccess &access,std::string label,Children children={},Logical logical={},std::shared_ptr<int> copies={}) {
        auto origin=capture_origin();Members stored;for(const auto &child:children)stored.push_back(access.member(child));
        return {{std::move(origin),{std::move(label),std::move(stored),access.member(logical),c::qualify_native(lemo::test::PlannerCounter{std::move(copies)})}}};
    }
public:
    Physical(PlanningOwnerAccess &access,GCArgs &&args) noexcept : TreeNode(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const Physical> children() const override {return this->member_view(fields_.get<1>());}
    const std::string &label() const {return fields_.get<0>();}
    Logical logical() const {return CurrentAccess::get().local(fields_.get<2>());}
    std::vector<AnyPtr> inner_children() const override {auto plan=logical();return plan?std::vector<AnyPtr>{plan}:std::vector<AnyPtr>{};}
    std::string node_name() const override {return label();}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
    void Trace(cppgc::Visitor *v) const override {TreeNode::Trace(v);fields_.Trace(v);}
protected:
    bool same_parameters(const Physical &other) const override {auto a=logical(),b=other.logical();return label()==other.label() && bool(a)==bool(b) && (!a || a->fast_equals(*b));}
    size_t parameter_hash() const override {return std::hash<std::string>{}(label());}
    Ptr copy_with_children(Children children) const override {
        auto copies=fields_.get<3>().get().value;
        if(copies && *copies<0)throw std::runtime_error("physical rebuild failure");if(copies)++*copies;
        return make_node<Physical>(label(),std::move(children),logical(),std::move(copies));
    }
private:c::PlanningFields<std::string,Members,cppgc::Member<const c::LogicalPlan>,Counter> fields_;
};
using P=Physical::Ptr;using Candidates=std::vector<P>;using Plans=c::PlanningIterator<P>;
P leaf(std::string label) {return make_node<Physical>(std::move(label));}
class Strategy;
struct Observations {
    using Action=std::function<Candidates(const Strategy &,const Logical &)>;
    using Collector=std::function<std::vector<std::pair<P,Logical>>(const P &)>;
    inline static thread_local Observations *current=nullptr;
    static uint64_t allocate_scope() {
        static std::atomic<uint64_t> next_scope{1};auto value=next_scope.load();
        do {if(value==std::numeric_limits<uint64_t>::max())throw std::overflow_error("planner observer scope exhausted");}
        while(!next_scope.compare_exchange_weak(value,value+1));return value;
    }
    const uint64_t scope=allocate_scope();
    Observations *previous=current;
    uint64_t next=0;
    std::map<uint64_t,Action> actions;
    std::map<uint64_t,Collector> collectors;
    std::map<uint64_t,std::function<Plans(Plans)>> pruners;
    Observations(){current=this;}~Observations(){current=previous;}
    static Observations &get(uint64_t expected) {if(!current || current->scope!=expected)throw std::logic_error("planner observer escaped invocation");return *current;}
};
class Strategy final : public c::GenericStrategy<Physical> {
public:
    using Function=Observations::Action;
    using Action=c::PlanningClosure<Candidates(const Strategy &,const Logical &)>;
    using Fields=c::PlanningFields<typename c::FieldCodec<Action>::Stored>;
    Strategy(PlanningOwnerAccess &access,Fields &&fields) noexcept : GenericStrategy(access),fields_(std::move(fields)) {}
    Candidates apply(const Logical &logical) const override {auto access=CurrentAccess::get();return c::FieldRead<typename c::FieldCodec<Action>::Stored>::read(access,fields_.get<0>())(*this,logical);}
    P defer(const Logical &logical) const {return plan_later(logical);}
    void Trace(cppgc::Visitor *v) const override {GenericStrategy::Trace(v);fields_.Trace(v);}
protected:P plan_later(const Logical &logical) const override {return make_node<Physical>("PlanLater",Candidates{},logical);}
private:Fields fields_;
};
auto make_strategy(Strategy::Function function) {
    auto &scope=*Observations::current;auto id=++scope.next;scope.actions.emplace(id,std::move(function));
    auto access=CurrentAccess::get();using Captures=std::tuple<uint64_t,uint64_t>;
    auto action=Strategy::Action::make(access,Captures{scope.scope,id},
        +[](PlanningOwnerAccess &,const Captures &captures,const Strategy &self,const Logical &logical) {
            return Observations::get(std::get<0>(captures)).actions.at(std::get<1>(captures))(self,logical);
        });
    Strategy::Fields fields(std::make_tuple(c::FieldCodec<Strategy::Action>::store(access,action)));
    return access.make_local<Strategy>(std::move(fields));
}
auto values_strategy(Candidates values) {
    auto access=CurrentAccess::get();using Captures=std::tuple<Candidates>;
    auto action=Strategy::Action::make(access,Captures{std::move(values)},
        +[](PlanningOwnerAccess &,const Captures &captures,const Strategy &,const Logical &) {return std::get<0>(captures);});
    Strategy::Fields fields(std::make_tuple(c::FieldCodec<Strategy::Action>::store(access,action)));
    return access.make_local<Strategy>(std::move(fields));
}
class Planner final : public c::QueryPlanner<Physical> {
public:
    using Collector=c::PlanningClosure<Placeholders(const P &)>;
    using Pruner=c::PlanningClosure<Plans(Plans)>;
    using Fields=c::PlanningFields<std::vector<cppgc::Member<const c::GenericStrategy<Physical>>>,
        std::optional<typename c::FieldCodec<Collector>::Stored>,std::optional<typename c::FieldCodec<Pruner>::Stored>,
        c::QualifiedNative<lemo::test::PlannerCounter>>;
    Planner(PlanningOwnerAccess &access,Fields &&fields) noexcept : QueryPlanner(access),fields_(std::move(fields)) {}
    ~Planner() noexcept override {const auto &deaths=fields_.get<3>().get().value;if(deaths)++*deaths;}
    mutable int strategy_lists=0,collections=0,prunes=0,plan_calls=0;
    void configure(std::vector<StrategyPtr> strategies) {
        auto access=CurrentAccess::get();std::vector<cppgc::Member<const c::GenericStrategy<Physical>>> stored;
        for(const auto &strategy:strategies)stored.push_back(access.member(strategy));fields_.get<0>()=std::move(stored);
    }
    void set_collector(Observations::Collector function) {
        auto &scope=*Observations::current;const auto id=++scope.next;scope.collectors.emplace(id,std::move(function));
        auto access=CurrentAccess::get();using Captures=std::tuple<uint64_t,uint64_t>;
        auto closure=Collector::make(access,Captures{scope.scope,id},+[](PlanningOwnerAccess &,const Captures &c,const P &plan){return Observations::get(std::get<0>(c)).collectors.at(std::get<1>(c))(plan);});
        fields_.get<1>()=c::FieldCodec<Collector>::store(access,closure);
    }
    void set_pruner(std::function<Plans(Plans)> function) {
        auto &scope=*Observations::current;const auto id=++scope.next;scope.pruners.emplace(id,std::move(function));
        auto access=CurrentAccess::get();using Captures=std::tuple<uint64_t,uint64_t>;
        auto closure=Pruner::make(access,Captures{scope.scope,id},+[](PlanningOwnerAccess &,const Captures &c,Plans plans){return Observations::get(std::get<0>(c)).pruners.at(std::get<1>(c))(std::move(plans));});
        fields_.get<2>()=c::FieldCodec<Pruner>::store(access,closure);
    }
    std::vector<StrategyPtr> strategies() const override {++strategy_lists;auto access=CurrentAccess::get();return c::FieldRead<std::decay_t<decltype(fields_.get<0>())>>::read(access,fields_.get<0>());}
    Plans plan(const Logical &logical) const override {++plan_calls;return c::QueryPlanner<Physical>::plan(logical);}
    void Trace(cppgc::Visitor *v) const override {QueryPlanner::Trace(v);fields_.Trace(v);}
protected:
    Placeholders collect_placeholders(const P &candidate) const override {
        ++collections;auto access=CurrentAccess::get();
        if(fields_.get<1>())return c::FieldRead<typename c::FieldCodec<Collector>::Stored>::read(access,*fields_.get<1>())(candidate);
        Placeholders result;candidate->foreach([&](const P &p){if(p->logical())result.emplace_back(p,p->logical());});return result;
    }
    Plans prune_plans(Plans plans) const override {
        ++prunes;if(!fields_.get<2>())return plans;auto access=CurrentAccess::get();
        return c::FieldRead<typename c::FieldCodec<Pruner>::Stored>::read(access,*fields_.get<2>())(std::move(plans));
    }
private:Fields fields_;
};
auto make_planner(std::shared_ptr<int> deaths={}) {
    auto access=CurrentAccess::get();Planner::Fields fields(std::make_tuple(
        std::vector<cppgc::Member<const c::GenericStrategy<Physical>>>{},
        std::optional<typename c::FieldCodec<Planner::Collector>::Stored>{},std::optional<typename c::FieldCodec<Planner::Pruner>::Stored>{},
        c::qualify_native(lemo::test::PlannerCounter{std::move(deaths)})));
    return access.make_local<Planner>(std::move(fields));
}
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
    auto logical=make_node<c::OneRowRelation>();auto planner=make_planner();auto calls=std::make_shared<std::vector<int>>();
    planner->configure({make_strategy([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(0);return {};}),make_strategy([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(1);return {leaf("first"),leaf("second")};}),make_strategy([calls](const Strategy &,const Logical &)->Candidates {calls->push_back(2);return {leaf("third")};})});
    auto plans=planner->plan(logical);
    check(*calls==std::vector<int>({0,1}) && planner->collections==1 && planner->prunes==1,"assert(hasNext) visits only the first retained candidate, strategies in order");
    check(plans.has_next() && plans.next()->label()=="first" && planner->collections==1,"prefetched first plan is not lost or recomputed");
    check(plans.next()->label()=="second" && *calls==std::vector<int>({0,1}),"strict strategy sequence is consumed before later strategies");
    check(plans.next()->label()=="third" && !plans.has_next() && *calls==std::vector<int>({0,1,2}),"later strategy remains lazy until earlier candidates are exhausted");
    auto pruned=make_planner();pruned->configure({make_strategy([](const Strategy &,const Logical &)->Candidates {return {leaf("bad"),leaf("good")};})});
    pruned->set_pruner([](Planner::Plans input) {auto access=CurrentAccess::get();return input.flat_map<P>(access,std::tuple<>{},
        +[](PlanningOwnerAccess &a,const std::tuple<> &,const P &p){return p->label()!="bad"?Plans::singleton(a,p):Plans::empty_iterator(a);});});
    auto good=pruned->plan(logical);check(good.next()->label()=="good" && !good.has_next(),"pruning hook controls candidates after expansion");
    auto all_pruned=make_planner();int apply_calls=0;all_pruned->configure({make_strategy([&](const Strategy &,const Logical &)->Candidates {++apply_calls;return {leaf("unused")};})});
    all_pruned->set_pruner([](Planner::Plans) {auto access=CurrentAccess::get();return Planner::Plans::empty_iterator(access);});
    rejects([&] {all_pruned->plan(logical);},"No plan for");check(apply_calls==0,"empty pruner can reject without consuming candidate input");
    auto empty=make_planner();rejects([&] {empty->plan(logical);},"No plan for");
    auto failing=make_planner();failing->configure({make_strategy([](const Strategy &,const Logical &)->Candidates {throw std::runtime_error("strategy failure");})});
    rejects([&] {failing->plan(logical);},"strategy failure");
}
void placeholder_consumption() {
    auto one=make_node<c::OneRowRelation>();auto left=make_node<c::Project>(c::Project::ProjectList{},one);auto right=make_node<c::Filter>(c::Literal::true_literal(),one);auto root=make_node<c::Union>(left,right);
    auto planner=make_planner();planner->configure({make_strategy([=](const Strategy &s,const Logical &logical)->Candidates {
        if (logical==root) return {make_node<Physical>("Pair",Candidates{s.defer(left),s.defer(right)})};
        if (logical==left) return {leaf("A1"),leaf("A2")};if (logical==right) return {leaf("B1"),leaf("B2")};return {};
    })});
    auto plans=planner->plan(root);check(planner->plan_calls==3,"all placeholder child cursors are created during the source fold");
    auto first=plans.next(),second=plans.next();check(first->children()[0]->label()=="A1" && first->children()[1]->label()=="B1" && second->children()[0]->label()=="A1" && second->children()[1]->label()=="B2" && !plans.has_next(),"fixed source single-pass childPlans yields no replay/cartesian A2 alternatives");
    auto deferred=make_planner();auto copies=std::make_shared<int>(0);
    deferred->configure({make_strategy([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{make_node<Physical>("Wrapper",Candidates{s.defer(left)},Logical{},copies)}:Candidates{leaf("deferred child")};})});
    auto deferred_plans=deferred->plan(root);check(*copies==0 && deferred_plans.has_next() && *copies==0,"plan/assert/hasNext does not prematurely construct final mapped physical candidate");
    check(deferred_plans.next()->children()[0]->label()=="deferred child" && *copies==1,"placeholder transform executes when the caller consumes the candidate");
    auto failure=make_planner();auto failure_copies=std::make_shared<int>(-1);
    failure->configure({make_strategy([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{make_node<Physical>("Wrapper",Candidates{s.defer(left)},Logical{},failure_copies)}:Candidates{leaf("child")};})});
    auto failure_plans=failure->plan(root);check(failure_plans.has_next(),"source availability check does not trigger physical rebuild failure");rejects([&] {failure_plans.next();},"physical rebuild failure");
    auto p1=make_node<Physical>("PlanLater",Candidates{},left),p2=make_node<Physical>("PlanLater",Candidates{},left);check(p1!=p2 && p1->fast_equals(*p2),"distinct but structurally equal placeholder fixture");
    auto identity=make_planner();identity->configure({make_strategy([=](const Strategy &,const Logical &logical)->Candidates {return logical==root?Candidates{make_node<Physical>("Pair",Candidates{p1,p2})}:Candidates{leaf("replacement")};})});
    identity->set_collector([=](const P &candidate)->Planner::Placeholders {return candidate->label()=="Pair"?Planner::Placeholders{{p1,left}}:Planner::Placeholders{};});
    auto replaced=identity->plan(root).next();check(replaced->children()[0]->label()=="replacement" && replaced->children()[1]==p2,"replacement uses pointer identity, never fastEquals or canonical equality");
    auto root_later=make_planner();root_later->configure({make_strategy([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{s.defer(left)}:Candidates{leaf("root replacement")};})});
    check(root_later->plan(root).next()->label()=="root replacement","placeholder can be the entire physical candidate");
    auto repeated=make_planner();repeated->configure({make_strategy([=](const Strategy &,const Logical &logical)->Candidates {return logical==root?Candidates{make_node<Physical>("Pair",Candidates{p1,p1})}:Candidates{leaf("shared replacement")};})});
    auto result=repeated->plan(root).next();check(result->children()[0]->label()=="shared replacement" && result->children()[1]->label()=="shared replacement" && repeated->plan_calls==3,"ordinary collection preserves duplicate placeholder occurrences; identity replacement reaches all equal pointers");
    auto unplannable=make_planner();unplannable->configure({make_strategy([=](const Strategy &s,const Logical &logical)->Candidates {return logical==root?Candidates{s.defer(left),leaf("later fallback")}:Candidates{};})});
    rejects([&] {unplannable->plan(root);},"No plan for");
}
void planner_lifetime() {
    lemo::execution::PlanningHeapHost host;
    auto deaths=std::make_shared<int>(0);
    auto root=host.export_root([&](PlanningOwnerAccess &) {
        auto planner=make_planner(deaths);planner->configure({values_strategy({leaf("one"),leaf("two")})});
        return planner->plan(make_node<c::OneRowRelation>()).state();
    });
    host.collect();check(*deaths==0,"lazy plan cursor lost its actual planner Member");
    host.invoke([&](PlanningOwnerAccess &access){
        Plans plans(access.borrow(root));
        check(plans.next()->label()=="one" && plans.next()->label()=="two" && !plans.has_next(),
            "lazy plans did not survive their original frame or preserve order");
    });
    host.collect();check(*deaths==1,"exhausted actual iterator failed to release planner graph");
    root.reset();host.collect();
    auto abandoned_deaths=std::make_shared<int>(0);
    auto abandoned=host.export_root([&](PlanningOwnerAccess &) {
        auto planner=make_planner(abandoned_deaths);
        planner->configure({values_strategy({leaf("first"),leaf("never requested")})});
        return planner->plan(make_node<c::OneRowRelation>()).state();
    });
    host.collect();check(*abandoned_deaths==0,"partly consumed cursor lost planner");
    abandoned.reset();host.collect();check(*abandoned_deaths==1,"discarded cursor retained planner cycle");
    static_assert(!std::is_default_constructible_v<Planner>,"stack planner has no unmanaged constructor");
    host.close();
}
}

TEST(QueryPlanner, CandidateOrderAndPruning) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        Observations scope;
        candidate_order_and_pruning();
    });
    host.close();
}

TEST(QueryPlanner, PlaceholderConsumption) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        Observations scope;
        placeholder_consumption();
    });
    host.close();
}

TEST(QueryPlanner, Iterators) {
    iterators();
}

TEST(QueryPlanner, PlannerLifetime) {
    planner_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
