#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <future>
#include <set>
#include <mutex>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}namespace d=duckdb;
using Plan=LogicalPlan::Ptr;using Attrs=LogicalPlan::Attributes;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
template<class F>void rejects(F f){try{f();}catch(const std::invalid_argument &){return;}throw std::runtime_error("expected CTE shape rejection");}
auto attribute(const char *name){return make<AttributeReference>(name,d::LogicalType::INTEGER);}
class Source final:public LeafNode {
    using StoredAttrs=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<StoredAttrs,StatisticsStored,std::optional<int64_t>,std::optional<int64_t>> fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs attrs,Statistics stats,std::optional<int64_t> rows={},std::optional<int64_t> per={}) {return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attrs>::store(access,attrs),FieldCodec<Statistics>::store(access,std::move(stats)),rows,per}};}
    Statistics source_statistics() const {auto access=CurrentAccess::get();return FieldRead<StatisticsStored>::read(access,fields_.get<1>());}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {auto access=CurrentAccess::get();return FieldRead<StoredAttrs>::read(access,fields_.get<0>());}
    Statistics compute_stats(const StatisticsOptions &) const override {return source_statistics();}
    std::optional<int64_t> max_rows() const override {return fields_.get<2>();}
    std::optional<int64_t> max_rows_per_partition() const override {return fields_.get<3>();}
    std::string node_name() const override {return "CTEStatsSource";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children({});}
    Ptr copy_with_children(Children) const override {return make<Source>(output(),source_statistics(),max_rows(),max_rows_per_partition());}
    bool same_parameters(const LogicalPlan &p) const override {const auto &o=static_cast<const Source &>(p);return output()==o.output() && source_statistics()==o.source_statistics() && max_rows()==o.max_rows() && max_rows_per_partition()==o.max_rows_per_partition();}
    size_t parameter_hash() const override {return output().size();}
private:PlanningFields<StoredAttrs,StatisticsStored,std::optional<int64_t>,std::optional<int64_t>> fields_;
};
class Command final:public CTEInChildren<UnaryNode> {
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<Command>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child) {return {capture_origin(),prepare_children(access,Children{child})};}
public:
    Command(PlanningOwnerAccess &access,GCArgs &&args) noexcept : CTEInChildren<UnaryNode>(access,std::move(args.origin),std::move(args.children)) {}
    Attributes output() const override {return child()->output();}
    std::string node_name() const override {return "CTEInChildrenFixture";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_expressions(Expressions) const override {return copy_with_children(Children{child()});}
    Ptr copy_with_children(Children c) const override {return make<Command>(c.at(0));}
    bool same_parameters(const LogicalPlan &) const override {return true;}
    size_t parameter_hash() const override {return 0;}
};
void references_and_instances() {
    auto a=attribute("a"),b=attribute("b");auto renamed=a->with_name("renamed");
    Statistics known(90,BigInt(3),{},true);
    auto ref=make<CTERelationRef>(42,true,Attrs{a,b,renamed},true,known,true);
    auto fresh=cast<const CTERelationRef>(ref->new_instance());auto attrs=fresh->output();
    check(attrs[0]->expr_id()!=a->expr_id()&&attrs[0]->expr_id()==attrs[2]->expr_id()&&attrs[1]->expr_id()!=attrs[0]->expr_id(),"CTE fresh instance preserves repeated ExprId equivalence");
    check(attrs[0]==attrs[2]&&attrs[0]->name()=="renamed","source AttributeMap last matching ExprId representative is retained");
    check(fresh->cte_id()==42&&fresh->resolved()&&fresh->is_streaming()&&fresh->recursive()&&fresh->stats_opt()==ref->stats_opt(),"fresh CTE preserves all non-output fields");
    check(ref->expressions().size()==3&&ref->references().empty()&&ref->produced_attributes()==ref->output_set(),"CTE output is ordinary expression field and source leaf references/production");
    auto unresolved=make<CTERelationRef>(42,false,Attrs{a},false);
    check(!unresolved->resolved()&&unresolved->output()[0]==a,"explicit resolved flag is independent of output attributes");
    StatisticsOptions options;options.default_size_in_bytes=1234;
    check(unresolved->compute_stats(options)==Statistics(1234)&&ref->compute_stats(options)==known,"optional reference statistics and query default bytes");
    check(ref->stats(options)==known,"prime original reference statistics cache");
    check(ref->with_new_stats({})->stats(options)==Statistics(1234)&&ref->stats(options)==known,"withNewStats does not mutate original or carry old cache");
    check(make<CTERelationRef>(0,true,Attrs{},false)->compute_stats({}).size_in_bytes==std::numeric_limits<int64_t>::max(),"source SQLConf default is conservative Long.MaxValue");
    auto loop=make<UnionLoopRef>(42,Attrs{a,a},true);
    auto loop_fresh=cast<const UnionLoopRef>(loop->new_instance());
    auto empty_loop=make<UnionLoopRef>(42,Attrs{},false);
    check(empty_loop->verbose_string_with_operator_id().find("Output: []")!=std::string::npos,"source empty output field omits length annotation");
    auto diagnostic=loop->verbose_string_with_operator_id();
    check(diagnostic.find("Loop id: 42")!=std::string::npos&&diagnostic.find("Output [2]")!=std::string::npos&&diagnostic.find("Accumulated: true")!=std::string::npos,"source loop reference operator-id diagnostics retain metadata and complete output");
    check(loop_fresh->output()[0]->expr_id()!=loop_fresh->output()[1]->expr_id(),"UnionLoopRef freshens each slot, unlike CTERelationRef");
    check(loop_fresh->loop_id()==42&&loop_fresh->accumulated()&&loop->compute_stats(options)==Statistics(1234),"recursive reference metadata and default stats");
    auto mapped=cast<const CTERelationRef>(ref->map_expressions([&](const Expression::Ptr &e)->Expression::Ptr{return e==a?b:e;}));
    check(mapped->output()[0]==b&&mapped->cte_id()==42&&mapped->stats_opt()==ref->stats_opt(),"output rewrite retains CTE fields");
    rejects([&]{ref->map_expressions([](const Expression::Ptr &)->Expression::Ptr{return Literal::true_literal();});});
    for(const Plan &p:std::vector<Plan>{ref,unresolved,loop}){auto clone=p->clone();check(clone!=p&&clone->fast_equals(*p)&&clone->hash_code()==p->hash_code(),"reference clone structural identity");}
    check(!ref->fast_equals(*ref->with_new_stats(Statistics(90,BigInt(4),{},true))),"same size but distinct row count is not structural equality");
}
void definitions_and_recursive_shapes() {
    auto a=attribute("a");auto leaf=make<LocalRelation>(Attrs{a});
    auto recursive=make<CTERelationRef>(7,false,Attrs{},false,std::nullopt,true);
    auto nonrecursive=make<CTERelationRef>(7,true,Attrs{a},false);
    auto other=make<CTERelationRef>(8,true,Attrs{a},false,std::nullopt,true);
    auto original=CTERelationDef::OriginalPlanWithPredicates{recursive,{Literal::true_literal(),Literal::false_literal()}};
    auto def=make<CTERelationDef>(leaf,7,original,true);
    check(def->resolved()&&def->output()==leaf->output()&&def->under_subquery(),"resolved definition forwards output");
    check(def->expressions().empty()&&def->children().size()==1&&!def->has_self_reference_as_cte_ref(),"originalPlanWithPredicates tuple is not ordinary expression or child traversal");
    auto unresolved=make<CTERelationDef>(recursive,7);
    check(!unresolved->resolved()&&unresolved->output().empty()&&unresolved->has_self_reference_as_cte_ref(),"unresolved recursive definition exposes empty output but detects self reference");
    check(!make<CTERelationDef>(nonrecursive,7)->has_self_reference_as_cte_ref()&&!make<CTERelationDef>(other,7)->has_self_reference_as_cte_ref(),"self reference requires matching id and recursive flag");
    auto loop_ref=make<UnionLoopRef>(7,Attrs{a},false);
    auto loop=make<UnionLoop>(7,leaf,make<SubqueryAlias>("recursive",loop_ref),5);
    auto loop_def=make<CTERelationDef>(loop,7);
    check(loop_def->has_self_reference_as_union_loop_ref()&&!loop_def->has_self_reference_as_cte_ref(),"UnionLoopRef self reference is a separate ordinary-tree search");
    check(!make<CTERelationDef>(loop,8)->has_self_reference_as_union_loop_ref(),"loop id must match definition");
    check(loop->anchor()==leaf&&loop->recursion()->children()[0]==loop_ref&&loop->limit()==5&&loop->output().size()==1,"UnionLoop retains anchor/recursion and UnionBase output");
    check(!loop->tree_pattern_bits().contains_pattern(TreePattern::UNION),"UnionLoop does not inherit concrete Union pattern");
    auto copy=cast<const CTERelationDef>(def->with_new_children({nonrecursive}));
    check(copy->id()==7&&copy->under_subquery()&&copy->original_plan_with_predicates()->first==recursive&&copy->original_plan_with_predicates()->second.size()==2,"definition copy retains hidden original tuple");
    auto changed=make<CTERelationDef>(leaf,7,CTERelationDef::OriginalPlanWithPredicates{recursive,{Literal::false_literal()}},true);
    check(!def->fast_equals(*changed),"hidden predicates are still case-class structural parameters");
    for(const Plan &p:std::vector<Plan>{def,loop_def,loop}){auto clone=p->clone();check(clone->fast_equals(*p)&&clone->hash_code()==p->hash_code(),"definition/loop clone retains complete identity");}
    std::set<int64_t> ids;std::mutex mutex;std::vector<std::future<void>> workers;
    workers.reserve(4);
    for(int t=0;t<4;++t)workers.push_back(std::async(std::launch::async,[&]{for(int i=0;i<100;++i){auto id=CTERelationDef::new_id();std::lock_guard<std::mutex> lock(mutex);ids.insert(id);}}));
    for(auto &worker:workers)worker.get();check(ids.size()==400,"definition allocator is unique across threads");
}
void wrappers_and_visitors() {
    auto a=attribute("a"),b=attribute("b");auto source=make<Source>(Attrs{a},Statistics(80,BigInt(5),{},true),9,2);
    auto main=make<Distinct>(source);auto body=make<Source>(Attrs{b},Statistics(9999,BigInt(77)));
    auto def=make<CTERelationDef>(body,9);auto with=make<WithCTE>(main,WithCTE::Definitions{def});
    check(with->children().size()==2&&with->children()[0]==def&&with->children()[1]==main&&with->plan()==main&&with->cte_defs()[0]==def,"WithCTE definitions precede final plan in ordinary children");
    check(with->output()==main->output()&&with->max_rows()==9&&with->max_rows_per_partition()==9,"WithCTE row bounds delegate exact main plan properties");
    // Distinct inherits maxRows but no special maxRowsPerPartition override;
    // direct Source tests distinguish the two fields independently.
    auto direct=make<WithCTE>(source,WithCTE::Definitions{def});
    check(direct->max_rows()==9&&direct->max_rows_per_partition()==2,"WithCTE preserves distinct row bounds");
    StatisticsOptions basic;basic.cbo_enabled=true;
    check(direct->stats(basic)==source->stats(basic),"CBO WithCTE fallback selects main plan stats without multiplying definitions");
    auto size=make<WithCTE>(source,WithCTE::Definitions{def});
    check(size->stats({})==source->stats({}),"size-only WithCTE visitor forwards complete main Statistics including runtime flag");
    DistinctKeyOptions keys;keys.propagate_distinct_keys_enabled=true;
    check(with->distinct_keys(keys)==main->distinct_keys(keys),"WithCTE forwards main distinct keys");
    auto replacement=make<LocalRelation>(Attrs{a});auto replaced=with->with_new_plan(replacement);
    check(replaced->plan()==replacement&&replaced->cte_defs()[0]==def&&with->plan()==main,"withNewPlan retains definitions and original identity");
    rejects([&]{with->with_new_children({replacement,main});});
    int visits=0;with->foreach([&](const Plan &){++visits;});check(visits==5,"ordinary traversal includes definition subtree followed by main subtree");
    auto unresolved=make<UnresolvedWith>(replacement,UnresolvedWith::Relations{{"x",make<SubqueryAlias>("x",body)},{"x",make<SubqueryAlias>("x",source)}},true);
    check(unresolved->children().size()==1&&unresolved->inner_children().size()==2&&unresolved->allow_recursion()&&unresolved->output()==replacement->output(),"UnresolvedWith keeps ordered named definitions as inner children, not ordinary children");
    int normal=0;unresolved->foreach([&](const Plan &){++normal;});check(normal==2,"ordinary traversal does not rewrite unresolved named relations");
    check(unresolved->tree_string().find("CTEStatsSource")!=std::string::npos&&unresolved->simple_string().find("CTE [x, x]")==0,"inner definitions remain visible in tree diagnostics with duplicate aliases");
    auto rewritten=cast<const UnresolvedWith>(unresolved->with_new_children({main}));
    check(rewritten->cte_relations()[0].second==unresolved->cte_relations()[0].second&&rewritten->allow_recursion(),"unresolved child replacement leaves inner relations intact");
    for(const Plan &p:std::vector<Plan>{with,unresolved})check(p->clone()->fast_equals(*p)&&p->clone()->hash_code()==p->hash_code(),"wrapper structural clone identity");
    auto command=make<Command>(replacement);auto wrapped=command->with_cte_defs({def});
    auto attached=cast<const WithCTE>(wrapped->children()[0]);check(attached&&attached->plan()==replacement&&attached->cte_defs()[0]==def,"CTEInChildren wraps each ordinary child without changing command family");
}
} // namespace

TEST(CatalystCteOperators, ReferencesAndInstances) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { references_and_instances(); });
}

TEST(CatalystCteOperators, DefinitionsAndRecursiveShapes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { definitions_and_recursive_shapes(); });
}

TEST(CatalystCteOperators, WrappersAndVisitors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { wrappers_and_visitors(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
