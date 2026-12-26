#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/optimizer/join_reorder_trace.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <iostream>
#include <limits>
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Plan = c::LogicalPlan::Ptr; using Expr = c::Expression::Ptr;
using Entries = c::AttributeMap<c::ColumnStat>::Entries;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using JoinPlan = c::JoinReorderDP::JoinPlan;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected CBO join reorder error");
}
class LogState final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<std::vector<std::string>> fields;};
    friend struct c::NodeFactory<LogState>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{std::vector<std::string>{}}};}
public:
    LogState(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    std::vector<std::string> &values()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<std::vector<std::string>> fields_;
};
class Source final : public c::LeafNode {
    using StoredOutput=c::FieldCodec<Attributes>::Stored;
    using StoredStats=c::FieldCodec<c::Statistics>::Stored;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<StoredOutput,std::optional<StoredStats>,int,bool,std::string,cppgc::Member<const LogState>> fields;};
    friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attributes output,c::Statistics stats){
        return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attributes>::store(access,std::move(output)),c::FieldCodec<c::Statistics>::store(access,std::move(stats)),0,false,{},nullptr}};
    }
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    c::Statistics statistics()const{auto access=c::CurrentAccess::get();return c::FieldRead<StoredStats>::read(access,*fields_.get<1>());}
    void set_rows(std::optional<c::BigInt> rows)const{auto value=statistics();value.row_count=std::move(rows);auto access=c::CurrentAccess::get();auto stored=c::FieldCodec<c::Statistics>::store(access,std::move(value));fields_.get<1>().emplace(std::move(stored));}
    int &reads()const{return fields_.get<2>();}bool &fail()const{return fields_.get<3>();}
    c::Statistics stats(const c::StatisticsOptions &)const override{
        ++reads();if(auto events=c::CurrentAccess::get().local(fields_.get<5>()))events->values().push_back(fields_.get<4>());
        if(fail())throw std::runtime_error(fields_.get<4>()+" stats failed");return statistics();
    }
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
    std::string node_name()const override{return "CBOStatsSource";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children)const override{return planning_node<Source>(output(),statistics());}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return this==&other;}
    size_t parameter_hash()const override{return 0;}
private:mutable c::PlanningFields<StoredOutput,std::optional<StoredStats>,int,bool,std::string,cppgc::Member<const LogState>> fields_;
};
auto attr(const char *name) { return planning_node<c::AttributeReference>(name, d::LogicalType::INTEGER); }
c::ColumnStat column(int count, int nulls = 0) {
    c::ColumnStat s; s.distinct_count = count; s.null_count = nulls;
    s.min = d::Value::INTEGER(1); s.max = d::Value::INTEGER(count); s.avg_len = s.max_len = 4; return s;
}
auto source(int rows, int bytes, Entries entries) {
    c::LogicalPlan::Attributes output; for (const auto &entry : entries) output.push_back(entry.first);
    return planning_node<Source>(output, c::Statistics(bytes, c::BigInt(rows), c::AttributeMap<c::ColumnStat>(entries)));
}
auto join(Plan a, Plan b, Expr condition, c::JoinType::Ptr type = planning_node<c::Inner>(), c::JoinHint hint = c::JoinHint::NONE) {
    return planning_node<c::Join>(std::move(a), std::move(b), std::move(type), std::move(condition), std::move(hint));
}
auto project(c::LogicalPlan::Attributes output, Plan child) {
    return planning_node<c::Project>(c::Project::ProjectList(output.begin(), output.end()), std::move(child));
}
c::CostBasedJoinReorderOptions enabled() {
    c::CostBasedJoinReorderOptions o; o.join_reorder_enabled = true; o.star_schema.statistics.cbo_enabled = true; return o;
}
const c::Join *top_join(Plan plan) {
    while (auto p = dynamic_cast<const c::Project *>((&*plan))) plan = p->child();
    return dynamic_cast<const c::Join *>((&*plan));
}
c::Cost intermediate_cost(const Plan &plan, const c::CostBasedJoinReorderOptions &o, bool root = true) {
    const auto *j = top_join(plan); if (!j) return {0,0};
    auto sum = intermediate_cost(j->left(), o, false) + intermediate_cost(j->right(), o, false);
    if (!root) { const auto s = plan->stats(o.star_schema.statistics); sum = sum + c::Cost{s.row_count.value(), s.size_in_bytes}; }
    return sum;
}
void assert_closed(const Plan &plan, const c::Expression::Children &conditions, const c::LogicalPlan::Attributes &output) {
    c::Expression::Children actual;
    plan->foreach([&](const Plan &node) {
        check(!dynamic_cast<const c::OrderedJoin *>((&*node)), "OrderedJoin markers must not escape rule/search result");
        if (const auto *j = dynamic_cast<const c::Join *>((&*node))) {
            check(dynamic_cast<const c::Inner *>((&*j->join_type())), "searched DP joins are actual Inner, including original Cross inputs");
            if (j->condition()) { auto parts = c::PredicateHelper::split_conjunctive_predicates(*j->condition()); actual.insert(actual.end(), parts.begin(), parts.end()); }
        }
    });
    check(c::ExpressionSet(actual) == c::ExpressionSet(conditions), "complete predicate set is retained independently of weak upstream tree helper");
    const auto result = plan->output(); check(result.size() == output.size(), "output count preserved");
    for (size_t i = 0; i < output.size(); ++i) check(result[i]->fast_equals(*output[i]), "exact output identity, metadata and order preserved");
}
struct Fixture {
    d::DuckDB database{nullptr}; d::Connection connection{database};
    lemo::CatalystExpressionCompiler compiler{connection, c::AttributeSeq({})};
    c::PlanningBorrow<const c::AttributeReference> a=attr("t1.k"), b=attr("t1.v"), cc=attr("t2.k"), e=attr("t3.v"), g=attr("t4.k"), h=attr("t4.v"), i=attr("t5.k"), v=attr("t5.v");
    c::PlanningBorrow<const Source> t1=source(1000,16000,{{a,column(2)},{b,column(10)}}), t2=source(20,240,{{cc,column(5)}}),
        t3=source(100,1200,{{e,column(100)}}), t4=source(2000,32000,{{g,column(2)},{h,column(10)}}),
        t5=source(20,240,{{i,column(5)},{v,column(5)}});
    Expr eq(Expr left, Expr right, bool safe=false) {
        c::PlanningBorrow<const c::BinaryComparison> comparison = safe ? c::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualNullSafe>(left,right)) :
            c::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(left,right));
        return compiler.bind_equality(comparison);
    }
    Plan three() { return join(join(t1,t2,eq(a,cc)),t3,eq(b,e)); }
};
void source_shapes(Fixture &f) {
    auto o=enabled(); auto ab=f.eq(f.a,f.cc), be=f.eq(f.b,f.e);
    auto original=join(join(f.t1,f.t2,ab),f.t3,be);
    auto output=original->output();
    auto expected=project(output,join(join(f.t1,f.t3,be),f.t2,ab));
    auto result=planning_node<c::CostBasedJoinReorder>(o)->apply(original);
    check(result->fast_equals(*expected), "source three-table fixture: cost1000 beats4000, with exact left/right conditions/output");
    auto exact = o;
    exact.dp_threshold = 3;
    check(planning_node<c::CostBasedJoinReorder>(exact)->apply(original)->fast_equals(*expected),
        "three inputs at the exact DP threshold remain eligible");
    assert_closed(result,{ab,be},output);
    check(intermediate_cost(result,o).card==1000 && intermediate_cost(original,o).card==4000, "independent intermediate-cost recurrence excludes final root");
    auto direct=c::JoinReorderDP::search(o,{f.t1,f.t2,f.t3},c::ExpressionSet({ab,be}),output);
    check(direct->fast_equals(*expected), "public DP search and rule produce the same source plan");
    auto narrow=project({f.b},original);
    auto narrow_expected=project({f.b},join(project({f.a,f.b},join(f.t1,f.t3,be)),f.t2,ab));
    auto narrow_result=planning_node<c::CostBasedJoinReorder>(o)->apply(narrow);
    check(narrow_result->fast_equals(*narrow_expected), "pure Attribute Project source fixture prunes consumed join columns and retains remaining keys");
    assert_closed(narrow_result,{ab,be},{f.b});
    c::LogicalPlan::Attributes order{f.a,f.b,f.e};
    std::vector<int> permutation{0,1,2};
    do {
        c::LogicalPlan::Attributes reordered; for(auto p:permutation)reordered.push_back(order[p]);
        auto plan=project(reordered,original);
        auto optimized=planning_node<c::CostBasedJoinReorder>(o)->apply(plan);
        assert_closed(optimized,{ab,be},reordered);
    } while(std::next_permutation(permutation.begin(),permutation.end()));
    auto ag=f.eq(f.a,f.g), he=f.eq(f.h,f.e);
    auto bushy_original=join(join(join(f.t1,f.t4,ag),f.t2,ab),f.t3,he);
    auto bushy_expected=project(bushy_original->output(),join(join(f.t1,f.t2,ab),join(f.t4,f.t3,he),ag));
    auto bushy=planning_node<c::CostBasedJoinReorder>(o)->apply(bushy_original);
    check(bushy->fast_equals(*bushy_expected) && intermediate_cost(bushy,o).card==6000, "source four-table bushy search chooses two small intermediates");
    assert_closed(bushy,{ag,ab,he},bushy_original->output());
    auto cross=join(join(f.t1,f.t2,ab,planning_node<c::Cross>()),f.t3,be,planning_node<c::Cross>());
    assert_closed(planning_node<c::CostBasedJoinReorder>(o)->apply(cross),{ab,be},cross->output());
    auto safe_ab=f.eq(f.a,f.cc,true);
    auto null_safe_original=join(join(f.t1,f.t2,safe_ab),f.t3,be);
    rejects([&]{planning_node<c::CostBasedJoinReorder>(o)->apply(null_safe_original);}, "native default Literal factory");
    auto with_defaults=o;
    auto access=c::CurrentAccess::get();
    with_defaults.star_schema.statistics.distinct_keys.default_literal=c::DefaultLiteralFactory::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const Expr &key) -> c::PlanningBorrow<const c::Literal> {
        if(key->data_type()!=d::LogicalType::INTEGER)throw std::runtime_error("fixture only supports native INTEGER defaults");
        return planning_node<c::Literal>(d::Value::INTEGER(0));
    });
    assert_closed(planning_node<c::CostBasedJoinReorder>(with_defaults)->apply(null_safe_original),{safe_ab,be},null_safe_original->output());
    auto union_plan=planning_node<c::Union>(original,original);
    auto union_result=planning_cast<const c::Union>(planning_node<c::CostBasedJoinReorder>(o)->apply(union_plan));
    check(union_result && union_result->children()[0]->fast_equals(*expected) && union_result->children()[1]->fast_equals(*expected),
        "source ordinary-tree recursion reorders both Union branches");
    auto hint=c::JoinHint::NONE;hint.left_hint=c::HintInfo{c::BROADCAST};
    auto hinted_parent=join(original,f.t4,f.eq(f.a,f.g),planning_node<c::Inner>(),hint);
    auto hinted_result=planning_cast<const c::Join>(planning_node<c::CostBasedJoinReorder>(o)->apply(hinted_parent));
    check(hinted_result && hinted_result->hint()==hint && hinted_result->left()->fast_equals(*expected),
        "hint boundary is opaque to extraction but does not stop optimization below it");
    auto outer_parent=join(original,f.t4,f.eq(f.a,f.g),planning_node<c::LeftOuter>());
    auto outer_result=planning_cast<const c::Join>(planning_node<c::CostBasedJoinReorder>(o)->apply(outer_parent));
    check(outer_result && dynamic_cast<const c::LeftOuter *>((&*outer_result->join_type())) && outer_result->left()->fast_equals(*expected),
        "outer join is retained while a nested eligible inner region is optimized");
    auto alias=planning_node<c::Alias>(f.a,"top_alias");
    auto alias_top=planning_node<c::Project>(c::Project::ProjectList{alias},original);
    auto alias_result=planning_cast<const c::Project>(planning_node<c::CostBasedJoinReorder>(o)->apply(alias_top));
    check(alias_result && alias_result->project_list()[0]==alias && alias_result->child()->fast_equals(*expected),
        "non-Attribute top Project is not extracted but does not become a new recursive traversal barrier");
    // A Project over a leaf remains one input item and contributes no root cost.
    auto leaf_project=project({f.i},f.t5);
    auto ai=f.eq(f.a,f.i);
    auto projected_item=project({f.b},join(join(f.t1,leaf_project,ai),f.t3,be));
    auto projected_result=planning_node<c::CostBasedJoinReorder>(o)->apply(projected_item);
    assert_closed(projected_result,{ai,be},{f.b});
}
void guards_and_marker(Fixture &f) {
    auto plan=f.three(); auto o=enabled();
    auto disabled=o; disabled.join_reorder_enabled=false;
    f.t1->fail()=true;
    check(planning_node<c::CostBasedJoinReorder>(disabled)->apply(plan)==plan, "join-reorder off is pointer no-op before stats");
    disabled=o; disabled.star_schema.statistics.cbo_enabled=false;
    check(planning_node<c::CostBasedJoinReorder>(disabled)->apply(plan)==plan, "CBO off independently bypasses all stats");
    auto below=o; below.dp_threshold=2;
    check(planning_node<c::CostBasedJoinReorder>(below)->apply(plan)->fast_equals(*plan), "threshold prevents whole-region search and leaves no marker");
    f.t1->fail()=false;
    auto invalid=o; invalid.dp_threshold=0;
    rejects([&]{(void)planning_node<c::CostBasedJoinReorder>(invalid);},"positive integer");
    invalid=o; invalid.cardinality_weight=std::numeric_limits<double>::quiet_NaN();
    rejects([&]{(void)planning_node<c::CostBasedJoinReorder>(invalid);},"[0, 1]");
    invalid.cardinality_weight=1.01;
    rejects([&]{(void)planning_node<c::CostBasedJoinReorder>(invalid);},"[0, 1]");
    auto large=o; large.dp_threshold=1000; large.validate(); // no artificial 64-item model limit
    f.t1->set_rows({}); f.t2->fail()=true;
    check(planning_node<c::CostBasedJoinReorder>(o)->apply(plan)->fast_equals(*plan), "unknown first row count short-circuits later leaf error and cleans marker");
    f.t1->set_rows(c::BigInt(1000));
    rejects([&]{planning_node<c::CostBasedJoinReorder>(o)->apply(plan);},"stats failed"); f.t2->fail()=false;
    auto hint=c::JoinHint::NONE; hint.left_hint=c::HintInfo{c::BROADCAST};
    auto hinted=join(join(f.t1,f.t2,f.eq(f.a,f.cc),planning_node<c::Inner>(),hint),f.t3,f.eq(f.b,f.e));
    check(planning_node<c::CostBasedJoinReorder>(o)->apply(hinted)->fast_equals(*hinted), "hinted child is one item, no crossing its boundary");
    auto alias=planning_node<c::Alias>(f.a,"renamed");
    auto barrier=planning_node<c::Project>(c::Project::ProjectList{alias,f.b},join(f.t1,f.t2,f.eq(f.a,f.cc)));
    auto blocked=join(barrier,f.t3,f.eq(f.b,f.e));
    check(planning_node<c::CostBasedJoinReorder>(o)->apply(blocked)->fast_equals(*blocked), "non-Attribute Project stops item extraction but marker traversal/cleanup still proceeds");
    auto marker=planning_node<c::OrderedJoin>(f.t1,f.t2,planning_node<c::LeftOuter>(),f.eq(f.a,f.cc));
    check(!marker->has_own_pattern(c::TreePattern::INNER_LIKE_JOIN) && marker->output()==join(f.t1,f.t2,f.eq(f.a,f.cc))->output(), "OrderedJoin raw concatenation and lack of own join pattern");
    auto copy=planning_cast<const c::OrderedJoin>(marker->with_new_children({f.t2,f.t1}));
    check(copy && copy->left()==f.t2 && copy->join_type()==marker->join_type() && copy->condition()==marker->condition(), "marker tree copy preserves its source fields");
    auto condition=f.eq(f.b,f.cc);
    auto expr_copy=planning_cast<const c::OrderedJoin>(marker->map_expressions([&](const Expr &){return condition;}));
    check(expr_copy && expr_copy->condition()==condition && expr_copy->left()==f.t1, "marker expression rewriting is part of the permanent LP tree contract");
    check(!expr_copy->fast_equals(*marker), "condition content participates in OrderedJoin structural identity");
    auto parent=project(marker->output(),marker);
    auto rewritten_parent=parent->map_children([&](const Plan &){return expr_copy;});
    const auto *rewritten_project=dynamic_cast<const c::Project *>((&*rewritten_parent));
    check(rewritten_project && rewritten_project->child()==expr_copy && !rewritten_parent->fast_equals(*parent),
        "parent mapChildren retains a child whose only change is OrderedJoin condition");
    auto cleaned=planning_node<c::CostBasedJoinReorder>(o)->apply(marker);
    check(dynamic_cast<const c::Join *>((&*cleaned)) && !dynamic_cast<const c::OrderedJoin *>((&*cleaned)), "final marker cleanup runs even without any real join pattern");
}
void cost_contracts(Fixture &f) {
    auto o=enabled(); JoinPlan a{{0},f.t1,{}, {300,80}}, b{{1},f.t2,{}, {500,30}};
    check(a.better_than(b,o) && !b.better_than(a,o) && !a.better_than(a,o) && !b.better_than(b,o), "source SPARK-33935 direct weighted geometric cost fixture");
    for(c::Cost zero:std::vector<c::Cost>{{0,30},{500,0},{0,0}}){auto z=b;z.plan_cost=zero;check(!a.better_than(z,o),"zero other cost is protected and cannot be replaced");}
    auto zero=a;zero.plan_cost={0,0};check(zero.better_than(b,o),"zero candidate may beat positive other");
    o.cardinality_weight=0;check(!a.better_than(b,o),"weight zero compares only size");
    o.cardinality_weight=1;check(a.better_than(b,o),"weight one compares only cardinality");
    o=enabled();const c::BigInt huge(std::string("1")+std::string(400,'0'));
    a.plan_cost={huge*3,huge*8};b.plan_cost={huge*5,huge*3};
    check(a.better_than(b,o),"400-digit source decimal ratios avoid Inf/Inf from premature Double conversion");
    f.t1->fail()=true; check(a.root_cost(o).card==0 && a.root_cost(o).size==0,"single-item root cost never inspects stats");f.t1->fail()=false;
    a.item_ids={0,1}; a.plan=project({f.a},join(f.t1,f.t2,f.eq(f.a,f.cc)));
    auto s=a.plan->stats(o.star_schema.statistics);auto cost=a.root_cost(o);
    check(cost.card==s.row_count && cost.size==s.size_in_bytes,"root cost reads pruned plan statistics rather than unprojected join");
    auto summed=c::Cost{huge,4}+c::Cost{huge,5};check(summed.card==huge*2 && summed.size==9,"Cost addition keeps unbounded planning counts");
    auto empty=c::ExpressionSet{};
    rejects([&]{c::JoinReorderDP::search(o,{f.t1,f.t2,f.t3},empty,f.three()->output());},"exactly one plan");
    auto ab=f.eq(f.a,f.cc);
    rejects([&]{c::JoinReorderDP::search(o,{f.t1,f.t2,f.t3},c::ExpressionSet({ab}),f.three()->output());},"exactly one plan");
}
void graph_filters_and_star_search(Fixture &f) {
    const c::JoinGraphInfo filters{{0,1},{2,3}};
    using Ids=c::JoinItemIds;
    check(c::JoinReorderDPFilters::star_join_filter({0},{1},filters), "union subset of star allowed");
    check(!c::JoinReorderDPFilters::star_join_filter({0},{2},filters), "unfinished star cannot attach a non-star input");
    check(c::JoinReorderDPFilters::star_join_filter({2},{3},filters), "non-star subtrees may be built independently");
    check(c::JoinReorderDPFilters::star_join_filter({0,1},{2},filters), "complete star can attach non-star input");
    check(c::JoinReorderDPFilters::star_join_filter({0,2},{1,3},filters), "union containing complete star allowed even for mixed partial sets");
    check(!c::JoinReorderDPFilters::star_join_filter({0,1},{1,2},filters), "overlap rejected before all other allow branches");
    check(c::JoinReorderDPFilters::star_join_filter({}, {2}, filters), "empty side obeys source subset rule");
    check(c::JoinReorderDPFilters::star_join_filter({7},{8},{{},{9}}) &&
        c::JoinReorderDPFilters::star_join_filter({7},{8},{{9},{}}), "either empty classification allows any disjoint combination");
    check(!c::JoinReorderDPFilters::star_join_filter({7},{7},{{},{}}), "empty classifications do not bypass overlap rejection");
    auto o=enabled();
    f.t1->fail()=true;
    check(!c::JoinReorderDPFilters::build_join_graph_info(o,{f.t1},{},{{f.t1,0}}), "DP star switch off does not call source detection or read stats");
    f.t1->fail()=false;
    auto log_state=planning_node<LogState>();auto &logs=log_state->values();auto access=c::CurrentAccess::get();
    o.debug_log=decltype(o.debug_log)::make(access,log_state,[](c::PlanningOwnerAccess &,const c::PlanningBorrow<const LogState> &state,const std::string &line){state->values().push_back(line);});
    auto ab=f.eq(f.a,f.cc), be=f.eq(f.b,f.e);
    auto items=std::vector<Plan>{f.t1,f.t2,f.t3};
    auto conditions=c::ExpressionSet({ab,be});auto output=f.three()->output();
    auto first=c::JoinReorderDP::search(o,items,conditions,output);
    for(int i=0;i<5;++i) check(c::JoinReorderDP::search(o,items,conditions,output)->fast_equals(*first), "linked memo gives stable result for identical input order across fresh searches");
    check(logs.size()==6 && logs.front().find("number of items: 3, number of plans in memo: 6")!=std::string::npos,
        "source completion diagnostic counts actual stored memo states, not generated candidates");
    // Exact equal-cost graph: first memo insertion is retained. We do not
    // claim invariance across different permutations of the source input.
    auto ta=attr("tie_a"),tb=attr("tie_b"),tc=attr("tie_c");
    auto t1=source(10,120,{{ta,column(10)}}),t2=source(10,120,{{tb,column(10)}}),t3=source(10,120,{{tc,column(10)}});
    auto ab_t=f.eq(ta,tb),ac_t=f.eq(ta,tc),bc_t=f.eq(tb,tc);
    auto tie_output=c::LogicalPlan::Attributes{ta,tb,tc};
    auto tie=c::JoinReorderDP::search(o,{t1,t2,t3},c::ExpressionSet({ab_t,ac_t,bc_t}),tie_output);
    const auto *tie_root=top_join(tie);const auto *tie_pair=top_join(tie_root->left());
    check(tie_pair && tie_pair->left()==t2 && tie_pair->right()==t3 && tie_root->right()==t1,
        "equal memo costs retain first complete candidate under insertion-order enumeration");
    check(logs.back().find("eligible pairs: 6, joins built: 4,") != std::string::npos,
        "triangle builds three pairs and only the first of three tied full joins");
    // Source StarJoinCostBasedReorderSuite Test1: a five-table graph with
    // three star members and two nullable non-star join keys.
    auto fk1=attr("f1_fk1"),fk2=attr("f1_fk2"),fk3=attr("f1_fk3"),fc1=attr("f1_c1"),fc2=attr("f1_c2"),
        d1k=attr("d1_pk"),d1b=attr("d1_c2"),d1c=attr("d1_c3"),d2k=attr("d2_pk"),d2b=attr("d2_c2"),d2c=attr("d2_c3"),
        t1k=attr("t1_c1"),t1b=attr("t1_c2"),t1c=attr("t1_c3"),t2k=attr("t2_c1"),t2b=attr("t2_c2"),t2c=attr("t2_c3");
    auto fact=source(1000,28000,{{fk1,column(100)},{fk2,column(100)},{fk3,column(100)},{fc1,column(100)},{fc2,column(100)}}),
        d1=source(100,3000,{{d1k,column(100)},{d1b,column(50)},{d1c,column(50)}}),
        d2=source(20,3000,{{d2k,column(20)},{d2b,column(10)},{d2c,column(10)}}),
        n1=source(50,3000,{{t1k,column(20,1)},{t1b,column(10,1)},{t1c,column(10,1)}}),
        n2=source(10,3000,{{t2k,column(5,1)},{t2b,column(5,1)},{t2c,column(5,1)}});
    auto fn1=f.eq(fc1,t1k),fn2=f.eq(fc2,t2k),fd1=f.eq(fk1,d1k),fd2=f.eq(fk2,d2k);
    auto graph_conditions=c::ExpressionSet({fn1,fn2,fd1,fd2});
    std::vector<Plan> graph_items{fact,n1,n2,d1,d2};
    c::JoinReorderDPFilters::ItemIndex index{{fact,0},{n1,1},{n2,2},{d1,3},{d2,4}};
    o.dp_star_filter=true;
    auto graph=c::JoinReorderDPFilters::build_join_graph_info(o,graph_items,graph_conditions,index);
    check(graph && graph->star_joins==Ids({0,3,4}) && graph->non_star_joins==Ids({1,2}), "source graph detects the star and non-star classifications");
    auto original=join(join(join(join(fact,n1,fn1),n2,fn2),d1,fd1),d2,fd2);
    auto optimized=planning_node<c::CostBasedJoinReorder>(o)->apply(original);
    auto expected=project(original->output(),join(join(join(join(fact,d2,fd2),d1,fd1),n2,fn2),n1,fn1));
    check(optimized->fast_equals(*expected), "source five-table star fixture completes star before regular tables");
    assert_closed(optimized,{fn1,fn2,fd1,fd2},original->output());
    auto all_star=c::JoinReorderDPFilters::build_join_graph_info(o,{fact,d1,d2},c::ExpressionSet({fd1,fd2}),{{fact,0},{d1,1},{d2,2}});
    check(!all_star, "whole graph star requires no additional star filter");
    check(!c::JoinReorderDPFilters::build_join_graph_info(o,{fact,n1,n2},c::ExpressionSet({fn1,fn2}),{{fact,0},{n1,1},{n2,2}}), "no star is a valid unfiltered graph");
    // itemIndex.toMap uses structural keys with last-write-wins, including
    // distinct Project objects with equal fields and child identities.
    auto fact_project=project(fact->output(),fact);
    auto equal_project=project(fact->output(),fact);
    auto structural_items=graph_items;structural_items[0]=fact_project;
    auto structural_index=index;structural_index[0]={fact_project,0};structural_index.push_back({equal_project,9});
    auto overwritten=c::JoinReorderDPFilters::build_join_graph_info(o,structural_items,graph_conditions,structural_index);
    check((&*fact_project)!=(&*equal_project) && fact_project->fast_equals(*equal_project) && overwritten &&
        overwritten->star_joins==Ids({9,3,4}), "structurally equal last key replaces earlier item index instead of pointer-key or first-key behavior");
}

}

TEST(CatalystCostBasedJoinReorder, BuildOnlyImprovingCandidates) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto a = attr("a"), b = attr("b"), c_key = attr("c");
        const auto small = source(1, 12, {{a, column(1)}});
        const auto middle = source(10, 120, {{b, column(1)}});
        const auto large = source(100, 1200, {{c_key, column(1)}});
        const c::Expression::Children edges{f.eq(a, b), f.eq(b, c_key)};
        const c::LogicalPlan::Attributes output{c_key};
        auto options = enabled();
        auto access = c::CurrentAccess::get();
        auto log = planning_node<LogState>();
        options.debug_log = decltype(options.debug_log)::make(access, log,
            [](c::PlanningOwnerAccess &, const c::PlanningBorrow<const LogState> &state,
               const std::string &line) { state->values().push_back(line); });
        // All keys equal 1. AB has 10 rows and BC has 1000. DP tries the
        // singleton at index zero against the complementary pair first.
        for (bool expensive_first : {true, false}) {
            const auto items = expensive_first ? std::vector<Plan>{small, middle, large}
                                               : std::vector<Plan>{large, middle, small};
            const auto result = c::JoinReorderDP::search(options, items, c::ExpressionSet(edges), output);
            assert_closed(result, edges, output);
            const auto *root = top_join(result);
            check(root && root->right() == large && root->left()->output().size() == 1 &&
                  root->left()->output().front()->fast_equals(*b),
                  "cheapest AB join must retain only the remaining key under its projection");
            check(intermediate_cost(result, options).card == 10, "wrong intermediate cardinality");
            check(!log->values().empty() && log->values().back().find(expensive_first
                ? "eligible pairs: 4, joins built: 4," : "eligible pairs: 4, joins built: 3,") != std::string::npos,
                "only a strictly cheaper full join should replace the first candidate");
        }
    });
}

TEST(CatalystCostBasedJoinReorder, ProtectIndependentAttachmentsWithoutKeyStats) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        static thread_local c::JoinReorderTrace last;
        const auto options = enabled();
        const auto rule = planning_node<c::CostBasedJoinReorder>(options);
        const auto a = attr("a"), b = attr("b"), c_key = attr("c");
        const auto x = attr("x"), y = attr("y");
        const auto trunk = source(1000, 12000, {{a, {}}});
        const auto ab = f.eq(a, b), ac = f.eq(a, c_key), xy = f.eq(x, y);
        const auto both = planning_node<c::And>(ac, xy);
        for (int known = 0; known <= 2; ++known) {
            const auto left = source(10, 160, {{b, column(10)}, {x, known ? column(2) : c::ColumnStat{}}});
            const auto right = source(20, 320, {{c_key, column(20)}, {y, known == 2 ? column(2) : c::ColumnStat{}}});
            const auto original = project({a}, join(join(trunk, left, ab), right, both));
            const c::ExpressionSet edges({ab, ac, xy});
            // Without a guard the 10 x 20 pair beats either join with the
            // 1000-row input, even when the pair has no usable key stats.
            const auto winner = c::JoinReorderDP::search(options, {trunk, left, right}, edges, {a});
            check(top_join(winner)->right() == trunk, "fixture must favor a new independent branch");
            const auto result = rule->apply(original);
            assert_closed(result, {ab, ac, xy}, {a});
            check(result->fast_equals(*(known == 2 ? winner : Plan(original))),
                "only matching stats on both sides of the new edge justify the branch");
            c::JoinReorderTrace::Scope trace([](const auto &record) noexcept { last = record; });
            check(rule->apply(original)->fast_equals(*result) && last.search_ns &&
                std::string(last.outcome) == (known == 2 ? "performed" : "unestimated_branch") &&
                last.join_order_changed == (known == 2), "trace must describe the accepted order");
            const auto chain = join(join(trunk, left, ab), right, xy);
            const auto reordered = rule->apply(chain);
            check(top_join(reordered)->right() == trunk && std::string(last.outcome) == "performed",
                "a chain still permits the cheaper pair without key stats");
            assert_closed(reordered, {ab, xy}, chain->output());
            const auto existing = join(join(right, left, xy), trunk, planning_node<c::And>(ab, ac));
            const auto kept = rule->apply(existing);
            check(top_join(kept)->right() == trunk && std::string(last.outcome) == "performed",
                "a pre-existing pair is not a new branch");
        }
    });
}

TEST(CatalystCostBasedJoinReorder, DeferUnestimatedEdgeAndKeepBothIndependentLookups) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto a = attr("a"), b = attr("b"), x = attr("x"), y = attr("y");
        const auto left = source(1000, 12000, {{a, {}}});
        const auto right = source(1000000, 12000000, {{b, {}}});
        // Each lookup supplies a separate key, like the week obtained from
        // a date lookup. Its equality is not implied by the other three.
        const auto x_key = attr("x_key"), y_key = attr("y_key");
        const auto small = source(2, 32, {{x_key, {}}, {x, {}}});
        const auto other = source(3, 48, {{y_key, {}}, {y, {}}});
        const auto ab = f.eq(a, b), ax = f.eq(a, x_key), by = f.eq(b, y_key), xy = f.eq(x, y);
        const auto original = project({b, a}, join(join(join(left, right, ab), small, ax), other,
            planning_node<c::And>(by, xy)));
        // X-Y alone is cheapest (6 rows). Even (A-X)-Y would cost less than
        // B-Y. Neither should displace the independent A-X and B-Y lookups.
        const auto result = planning_node<c::CostBasedJoinReorder>(enabled())->apply(original);
        assert_closed(result, {ab, ax, by, xy}, {b, a});
        const auto *root = top_join(result);
        ASSERT_TRUE(root && top_join(root->left()) && top_join(root->right()));
        const auto conditions = c::PredicateHelper::split_conjunctive_predicates(*root->condition());
        EXPECT_TRUE(c::ExpressionSet(conditions) == c::ExpressionSet({ab, xy}));
        EXPECT_TRUE((*top_join(root->left())->condition())->semantic_equals(*ax));
        EXPECT_TRUE((*top_join(root->right())->condition())->semantic_equals(*by));

        // A residual cannot add a hash key. Nor can two lookups of A
        // constrain its join with B, even if the lookup keys are equal.
        const auto residual = planning_node<c::Not>(xy);
        const auto no_key = project({b, a}, join(join(join(left, right, ab), small, ax), other,
            planning_node<c::And>(by, residual)));
        static thread_local c::JoinReorderTrace last;
        c::JoinReorderTrace::Scope trace([](const auto &record) noexcept { last = record; });
        const auto kept = planning_node<c::CostBasedJoinReorder>(enabled())->apply(no_key);
        assert_closed(kept, {ab, ax, by, residual}, {b, a});
        EXPECT_TRUE(kept->fast_equals(*no_key));
        EXPECT_EQ(std::string(last.outcome), "unestimated_branch");
        const auto ay = f.eq(a, y_key);
        const auto same_side = project({b, a}, join(join(join(left, right, ab), small, ax), other,
            planning_node<c::And>(ay, xy)));
        const auto unchanged = planning_node<c::CostBasedJoinReorder>(enabled())->apply(same_side);
        assert_closed(unchanged, {ab, ax, ay, xy}, {b, a});
        EXPECT_TRUE(unchanged->fast_equals(*same_side));
        EXPECT_EQ(std::string(last.outcome), "unestimated_branch");
    });
}

TEST(CatalystCostBasedJoinReorder, WeighProjectedPayloadBeforeSeparatingAnUnestimatedPair) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto a = attr("a"), b = attr("b"), ax = attr("ax"), by = attr("by");
        const auto x = attr("x"), y = attr("y"), p = attr("p"), q = attr("q");
        const auto ab = f.eq(a, b), lookup_x = f.eq(ax, x), lookup_y = f.eq(by, y);
        const auto dim = source(10, 200, {{x, {}}, {p, {}}, {q, {}}});
        const auto other = source(1000, 16000, {{b, {}}, {by, {}}});
        const auto small = source(20, 240, {{y, {}}});
        const auto exercise = [&](int rows, const Plan &lookup, bool wide, bool protect, bool reverse = false,
                bool only_rows = false) {
            const auto main = source(rows, rows * 16, {{a, {}}, {ax, {}}});
            const auto pair = reverse ? join(other, main, ab) : join(main, other, ab);
            c::LogicalPlan::Attributes output{a, p};
            if (wide) output.push_back(q);
            const auto original = project(output, join(join(pair, lookup, lookup_x), small, lookup_y));
            auto options = enabled();
            if (only_rows) options.cardinality_weight = 1;
            const auto winner = c::JoinReorderDP::search(options,
                {pair->left(), pair->right(), lookup, small}, c::ExpressionSet({ab, lookup_x, lookup_y}), output);
            const auto *root = top_join(winner);
            ASSERT_TRUE(root && top_join(root->left()) && top_join(root->right()));
            static thread_local c::JoinReorderTrace last;
            c::JoinReorderTrace::Scope trace([](const auto &record) noexcept { last = record; });
            const auto result = planning_node<c::CostBasedJoinReorder>(options)->apply(original);
            assert_closed(result, {ab, lookup_x, lookup_y}, output);
            EXPECT_TRUE(result->fast_equals(*(protect ? Plan(original) : winner)));
            EXPECT_EQ(std::string(last.outcome), protect ? "wide_unestimated_branch" : "performed");
            EXPECT_EQ(last.join_order_changed, !protect);
        };
        // After pruning, two 4-byte values replace one 4-byte key. At 4000
        // rows the extra bytes exactly equal the other input (1000 x 16).
        exercise(4000, dim, true, false);
        exercise(4001, dim, true, true);
        exercise(4001, dim, true, true, true);
        exercise(4001, dim, false, false);
        exercise(4001, dim, true, false, false, true);
        exercise(4001, planning_node<c::Filter>(planning_node<c::IsNotNull>(x), dim), true, true);
        exercise(4001, planning_node<c::Filter>(f.eq(p, q), dim), true, false);
    });
}

TEST(CatalystCostBasedJoinReorder, WideBranchRespectsKeyEvidenceOnTheRelevantEdge) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto a = attr("a"), b = attr("b"), ax = attr("ax"), by = attr("by");
        const auto x = attr("x"), y = attr("y"), p = attr("p"), q = attr("q");
        const auto ab = f.eq(a, b), lookup_x = f.eq(ax, x), lookup_y = f.eq(by, y);
        const auto options = enabled();
        const auto rule = planning_node<c::CostBasedJoinReorder>(options);
        // NDV 1 keeps the product estimate, so the evidence check alone
        // determines whether to accept the same bushy DP plan.
        for (int edge = 0; edge < 3; ++edge) {
            const auto key = [&](int id) { return id == edge ? column(1) : c::ColumnStat{}; };
            const auto main = source(10000, 160000, {{a, key(0)}, {ax, key(1)}});
            const auto other = source(1000, 16000, {{b, key(0)}, {by, key(2)}});
            const auto dim = source(10, 200, {{x, key(1)}, {p, {}}, {q, {}}});
            const auto small = source(20, 240, {{y, key(2)}});
            const auto original = project({a, p, q}, join(join(join(main, other, ab), dim, lookup_x), small, lookup_y));
            const auto winner = c::JoinReorderDP::search(options, {main, other, dim, small},
                c::ExpressionSet({ab, lookup_x, lookup_y}), {a, p, q});
            const auto *root = top_join(winner);
            ASSERT_TRUE(root && top_join(root->left()) && top_join(root->right()));
            const auto result = rule->apply(original);
            assert_closed(result, {ab, lookup_x, lookup_y}, {a, p, q});
            EXPECT_TRUE(result->fast_equals(*(edge == 2 ? Plan(original) : winner))) << edge;
        }
    });
}

TEST(CatalystCostBasedJoinReorder, ConnectedSubsetBudget) {
    for (int count : {4, 6, 8}) {
        for (int round = 0; round <= 4; ++round) {
            for (int position = 0; position < 2; ++position) {
                const bool star = (round + position) % 2 != 0;
                lemo::test::physical::owner_run([&] {
                    Fixture fixture;
                    auto center = attr("key0");
                    auto previous = center;
                    Plan plan = source(1000, 12000, {{center, column(1000)}});
                    c::Expression::Children conditions;
                    for (int i = 1; i < count; ++i) {
                        auto key = attr(("key" + std::to_string(i)).c_str());
                        const int rows = i == count - 1 ? 10 : 1000;
                        conditions.push_back(fixture.eq(star ? center : previous, key));
                        plan = join(plan, source(rows, rows * 12, {{key, column(rows)}}), conditions.back());
                        previous = key;
                    }
                    auto options = enabled();
                    auto log = planning_node<LogState>();
                    auto access = c::CurrentAccess::get();
                    options.debug_log = decltype(options.debug_log)::make(access, log,
                        [](c::PlanningOwnerAccess &, const c::PlanningBorrow<const LogState> &state,
                           const std::string &line) { state->values().push_back(line); });
                    auto rule = planning_node<c::CostBasedJoinReorder>(options);
                    const auto start = std::chrono::steady_clock::now();
                    const auto result = rule->apply(plan);
                    const auto elapsed = std::chrono::steady_clock::now() - start;
                    // Chain subsets are intervals. A star has all center-containing
                    // subsets plus the singleton leaves. There is no star pruning.
                    const int states = star ? (1 << (count - 1)) + count - 1 : count * (count + 1) / 2;
                    const auto suffix = "number of items: " + std::to_string(count) +
                        ", number of plans in memo: " + std::to_string(states);
                    check(log->values().size() == 1 && log->values().front().size() >= suffix.size() &&
                        log->values().front().substr(log->values().front().size() - suffix.size()) == suffix,
                        "DP memo must contain one entry per connected subset");
                    assert_closed(result, conditions, plan->output());
                    std::cout << "join_search shape=" << (star ? "star" : "chain") << " inputs=" << count
                              << " round=" << round << " states=" << states << " rule_ns="
                              << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << '\n';
                });
            }
        }
    }
}

TEST(CatalystCostBasedJoinReorder, TraceSearchAndStableOrder) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        static thread_local c::JoinReorderTrace last;
        static thread_local unsigned calls;
        calls = 0;
        const auto rule = planning_node<c::CostBasedJoinReorder>(enabled());
        const auto plan = f.three();
        const auto baseline = rule->apply(plan);
        {
            c::JoinReorderTrace::Scope trace([](const auto &value) noexcept { ++calls; last = value; });
            const auto result = rule->apply(plan);
            check(calls == 1 && result->fast_equals(*baseline) && std::string(last.outcome) == "performed" &&
                last.input_relations == 3 && last.checked_row_counts == 3 && last.known_row_counts == 3 &&
                last.join_order_changed == true && last.search_ns && last.key_counts_available &&
                last.join_keys == 2 && last.join_keys_with_stats == 2, "trace must describe the selected three-way join");
            const auto stable = rule->apply(result);
            check(calls == 2 && last.join_order_changed == false && stable->fast_equals(*baseline),
                "restoring output projection must not count as a changed join order");
        }
        check(!c::JoinReorderTrace::observer(), "trace observer leaked beyond its scope");
    });
}

TEST(CatalystCostBasedJoinReorder, TraceShortCircuitAndFailure) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        static thread_local c::JoinReorderTrace last;
        static thread_local unsigned calls;
        calls = 0;
        c::JoinReorderTrace::Scope trace([](const auto &value) noexcept { ++calls; last = value; });
        auto options = enabled();
        auto plan = f.three();
        f.t2->fail() = true;
        options.dp_threshold = 2;
        planning_node<c::CostBasedJoinReorder>(options)->apply(plan);
        check(calls == 1 && std::string(last.outcome) == "above_threshold" && !last.checked_row_counts &&
            !last.search_ns, "trace must not trigger statistics for an oversized region");
        f.t1->set_rows({});
        auto rule = planning_node<c::CostBasedJoinReorder>(enabled());
        check(rule->apply(plan)->fast_equals(*plan) && calls == 2 && std::string(last.outcome) == "missing_row_count" &&
            last.checked_row_counts == 1 && !last.known_row_counts && !last.join_order_changed.has_value(),
            "missing count must stop before the failing second input");
        f.t1->set_rows(c::BigInt(1000));
        rejects([&] { rule->apply(plan); }, "stats failed");
        check(calls == 3 && std::string(last.outcome) == "failed" && !last.search_ns,
            "statistics errors must propagate without reporting a skipped or successful search");
    });
}

TEST(CatalystCostBasedJoinReorder, SourceShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        source_shapes(f);
    });
}

TEST(CatalystCostBasedJoinReorder, PreserveSingleInputConjuncts) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto ab = f.eq(f.a, f.cc);
        const auto be = f.eq(f.b, f.e);
        const auto local = f.eq(f.a, f.b);
        const auto input = join(join(f.t1, f.t2, ab), f.t3, planning_node<c::And>(be, local));
        // With wide output, dropping the predicate does not change the output set.
        const auto result = planning_node<c::CostBasedJoinReorder>(enabled())->apply(input);
        assert_closed(result, {ab, be, local}, input->output());
        check(result->fast_equals(*input), "retain the original evaluation site of the local predicate");
    });
}

TEST(CatalystCostBasedJoinReorder, PreserveProjectedSingleInputConjunct) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto rule = planning_node<c::CostBasedJoinReorder>(enabled());
        const auto ab = f.eq(f.a, f.cc);
        const auto be = f.eq(f.b, f.e);
        const auto local = f.eq(f.a, f.b);
        const auto input = join(join(f.t1, f.t2, ab), f.t3, planning_node<c::And>(be, local));
        const auto narrow = project({f.e}, input);
        static thread_local c::JoinReorderTrace last;
        static thread_local unsigned calls;
        calls = 0;
        c::JoinReorderTrace::Scope trace([](const auto &value) noexcept { ++calls; last = value; });
        const auto result = rule->apply(narrow);
        assert_closed(result, {ab, be, local}, narrow->output());
        check(result->fast_equals(*narrow) && calls == 1 &&
            std::string(last.outcome) == "single_input_condition" && !last.search_ns &&
            !last.join_order_changed.has_value(), "skip the whole region without rewriting the local predicate");
        const auto eligible = f.three();
        const auto reordered = rule->apply(eligible);
        assert_closed(reordered, {ab, be}, eligible->output());
        check(calls == 2 && std::string(last.outcome) == "performed" && last.join_order_changed == true,
            "cross-input conditions still allow cost-based reordering");
    });
}

TEST(CatalystCostBasedJoinReorder, RejectUnconsumedDirectSearchCondition) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        const auto never = planning_node<c::Literal>(d::Value::BOOLEAN(false));
        const auto ab = f.eq(f.a, f.cc);
        const auto be = f.eq(f.b, f.e);
        const auto input = join(join(f.t1, f.t2, ab), f.t3, planning_node<c::And>(be, never));
        const auto result = planning_node<c::CostBasedJoinReorder>(enabled())->apply(input);
        assert_closed(result, {ab, be, never}, input->output());
        rejects([&] {
            c::JoinReorderDP::search(enabled(), {f.t1, f.t2, f.t3}, c::ExpressionSet({ab, be, never}), input->output());
        }, "unconsumed");
    });
}

TEST(CatalystCostBasedJoinReorder, GuardsAndMarker) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        guards_and_marker(f);
    });
}

TEST(CatalystCostBasedJoinReorder, CostContracts) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        cost_contracts(f);
    });
}

TEST(CatalystCostBasedJoinReorder, GraphFiltersAndStarSearch) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        graph_filters_and_star_search(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
