#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/optimize_one_row_plan.hpp"
#include "lemo/catalyst/optimizer/replace_distinct_with_aggregate.hpp"
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/optimizer/convert_to_local_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include <iostream>

// Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// OptimizeOneRowPlan.scala and OptimizeOneRowPlanSuite.scala.
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
namespace sql = lemo::sql::internal;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class T> auto as(const LP &plan) {
    auto result = cast<const T>(plan);
    check(bool(result), "unexpected logical node");
    return result;
}
auto number(int n) { return make<Literal>(d::Value::INTEGER(n)); }
auto sorted(LP child, bool global = true) {
    auto order = make<SortOrder>(child->output().at(0), SortDirection::ascending());
    return make<Sort>(SortOrder::Ordering{order}, global, std::move(child));
}
// Metadata-only bound fixture. It is never passed to a native executor.
class BoundSource final:public LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const Attribute>,std::optional<int64_t>,std::optional<int64_t>,bool>fields;};friend struct NodeFactory<BoundSource>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributePtr a,std::optional<int64_t>total,std::optional<int64_t>partition,bool streaming=false){return {capture_origin(),prepare_children(access,{}),{access.member(a),total,partition,streaming}};}
    AttributePtr a()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    BoundSource(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return {a()};}std::optional<int64_t>max_rows()const override{return fields_.get<1>();}
    std::optional<int64_t>max_rows_per_partition()const override{return fields_.get<2>();}bool is_streaming()const override{return fields_.get<3>();}
    std::string node_name()const override{return "OneRowBoundFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"bound source has no children");return make<BoundSource>(a(),max_rows(),max_rows_per_partition(),is_streaming());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"bound source has no expressions");return make<BoundSource>(a(),max_rows(),max_rows_per_partition(),is_streaming());}
    bool same_parameters(const LogicalPlan&other)const override{const auto &s=static_cast<const BoundSource&>(other);return a()->fast_equals(*s.a())&&max_rows()==s.max_rows()&&max_rows_per_partition()==s.max_rows_per_partition()&&is_streaming()==s.is_streaming();}
    size_t parameter_hash()const override{return a()->hash_code();}
private:PlanningFields<cppgc::Member<const Attribute>,std::optional<int64_t>,std::optional<int64_t>,bool>fields_;
};
class Hint final:public AggregateHint {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Hint>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Hint(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateHint(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateHint::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
class SourceBatch final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "OptimizeOneRowSourceBatch";}
    std::vector<Batch>batches()const override{return {{"Replace Operators",once,{make<ReplaceDistinctWithAggregate>()}},{"Eliminate Sorts",once,{make<EliminateSorts>()}},{"Optimize One Row Plan",fixed_point(10),{make<OptimizeOneRowPlan>()}}};}
private:PlanningFields<>fields_;
};
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease;
    std::shared_ptr<d::Connection> connection;
    explicit Fixture(d::DuckDB *retained=nullptr):lease(lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(retained?*retained:database))),connection(lease.get()){}
    AttributePtr a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    PlanningBorrow<const LocalRelationData> data(const std::string &query) {
        auto result = connection->Query(query);
        if (result->HasError()) throw std::runtime_error(result->GetError());
        std::vector<d::unique_ptr<d::DataChunk>> chunks;
        while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
        std::vector<std::reference_wrapper<d::DataChunk>> refs;
        for (auto &chunk : chunks) refs.push_back(*chunk);
        return lemo::catalyst_local_relation_data(
            std::make_shared<lemo::NativeLocalRelationData>(lease, result->GetTypes(), refs));
    }
    LP relation(const std::string &query, bool streaming = false) {
        return make<LocalRelation>(LogicalPlan::Attributes{a}, data(query), streaming);
    }
    LP bound(std::optional<int64_t> total, std::optional<int64_t> per_partition = {}, bool streaming = false) {
        return make<BoundSource>(a, total, per_partition, streaming);
    }
    auto grouped(LP child) {
        return make<Aggregate>(LogicalPlan::Expressions{a}, Aggregate::AggregateList{a}, std::move(child));
    }
};
void sort_bounds_and_order() {
    Fixture f; auto rule=make<OptimizeOneRowPlan>();
    auto irrelevant = f.bound({});
    check(rule->apply(irrelevant) == irrelevant, "irrelevant tree retains identity");
    for (int64_t count : {0, 1}) for (bool global : {false, true}) {
        auto input = f.bound(count);
        check(rule->apply(sorted(input, global)) == input, "total zero/one removes both sort kinds");
        check(rule->apply(sorted(sorted(input, global), global)) == input, "bottom-up removes nested sorts in one pass");
    }
    for (auto total : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto input = f.bound(total, 1);
        auto global = sorted(input);
        check(rule->apply(global) == global, "partition bound alone never removes global sort");
        check(rule->apply(sorted(input, false)) == input, "partition one removes local sort");
    }
    for (auto per_partition : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto input = f.bound({}, per_partition);
        auto local = sorted(input, false);
        check(rule->apply(local) == local, "unknown or large partition bound retains local sort");
    }
    auto empty_union = make<Union>(LogicalPlan::Children{
        make<LocalLimit>(number(0), f.bound({})),
        make<LocalLimit>(number(0), f.bound(2))});
    check(rule->apply(sorted(empty_union, false)) == empty_union,
        "source union of local zero limits carries partition bound");
    auto limited = make<GlobalLimit>(number(1), f.bound(2));
    check(make<SourceBatch>()->execute(sorted(sorted(limited))) == limited,
        "source batch removes nested order by above global limit one");
    bool rejected = false;
    try { rule->apply({}); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "null input rejects explicitly");
}
auto grouping_and_native_projection(d::DuckDB &database) {
    Fixture f(&database); auto rule=make<OptimizeOneRowPlan>();
    auto alias = make<Alias>(f.a, "renamed");
    for (const auto &query : {"SELECT 7::INTEGER AS a", "SELECT NULL::INTEGER AS a", "SELECT 7::INTEGER AS a WHERE FALSE"}) {
        auto input = f.relation(query);
        auto aggregate = make<Aggregate>(LogicalPlan::Expressions{f.a},
            Aggregate::AggregateList{alias}, input, make<Hint>());
        auto project = as<Project>(rule->apply(aggregate));
        check(project->child() == input && project->project_list()[0] == alias && project->same_output(*aggregate),
            "group-only project preserves output alias and ExprId on zero/one rows");
        auto converted = as<LocalRelation>(make<ConvertToLocalRelation>(make<lemo::NativeLocalRelationEvaluator>(f.lease))->apply(project));
        check(converted->data() && converted->data()->equals(*f.data(query)),
            "existing native project consumer preserves empty/value/NULL rows");
        auto distinct = make<Distinct>(input);
        check(as<Project>(make<SourceBatch>()->execute(distinct))->same_output(*distinct),
            "real ReplaceDistinctWithAggregate feeds grouping-only branch");
        auto complex = sorted(f.grouped(input));
        check(bool(cast<const Project>(make<SourceBatch>()->execute(complex))),
            "source grouping and order by compose in real batch");
    }
    auto computed = lemo::bind_native_binary_arithmetic(*f.connection, make<Add>(f.a, number(1)));
    auto computed_alias = make<Alias>(computed, "incremented");
    auto computed_group = make<Aggregate>(LogicalPlan::Expressions{computed},
        Aggregate::AggregateList{computed_alias}, f.relation("SELECT 7::INTEGER AS a"));
    auto computed_project = as<Project>(rule->apply(computed_group));
    check(computed_project->project_list()[0] == computed_alias && computed_project->same_output(*computed_group),
        "source computed grouping expression keeps its original alias identity");
    auto computed_rows = as<LocalRelation>(make<ConvertToLocalRelation>(make<lemo::NativeLocalRelationEvaluator>(f.lease))->apply(computed_project));
    check(computed_rows->data() && computed_rows->data()->equals(*f.data("SELECT 8::INTEGER AS incremented")),
        "existing native consumer executes original bound grouping expression");
    auto large = f.grouped(f.bound(2));
    check(rule->apply(large) == large, "group-only aggregate over two rows retained");
    auto unknown = f.grouped(f.bound({}));
    check(rule->apply(unknown) == unknown, "unknown total retains group-only aggregate");
    auto constant = make<Alias>(number(1), "constant");
    auto global_constant = make<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{constant}, f.bound(0));
    check(rule->apply(global_constant) == global_constant,
        "empty grouping is never converted to project on empty input");
    auto folded_output = make<Aggregate>(LogicalPlan::Expressions{f.a},
        Aggregate::AggregateList{constant}, f.bound(1));
    check(as<Project>(rule->apply(folded_output))->project_list()[0] == constant,
        "source groupOnly permits foldable output");
    return computed_rows;
}
void distinct_copy_contracts() {
    Fixture f; auto rule=make<OptimizeOneRowPlan>();
    const auto sum = lemo::bind_native_sum(*f.connection, f.a);
    auto hint = make<Hint>();
    auto predicate = make<IsNotNull>(f.a);
    for (auto mode : {AggregateMode::Partial, AggregateMode::PartialMerge, AggregateMode::Final, AggregateMode::Complete}) {
        for (bool grouped : {false, true}) for (int64_t count : {0, 1}) {
            auto call = make<AggregateExpression>(sum, mode, true, predicate);
            auto alias = make<Alias>(call, "sum_result");
            auto original = make<Aggregate>(grouped ? LogicalPlan::Expressions{f.a} : LogicalPlan::Expressions{},
                Aggregate::AggregateList{alias}, f.bound(count), hint);
            auto rewritten = as<Aggregate>(rule->apply(original));
            auto output = cast<const Alias>(rewritten->aggregate_expressions().at(0));
            check(bool(output), "aggregate alias retained");
            auto copied = cast<const AggregateExpression>(output->child());
            check(copied && !copied->is_distinct() && copied->aggregate_function() == sum && copied->mode() == mode &&
                copied->filter() == call->filter() && copied->result_id() == call->result_id(),
                "only DISTINCT changes; function/mode/filter/resultId remain intact");
            check(output->expr_id() == alias->expr_id() && rewritten->same_output(*original) &&
                rewritten->hint() == hint && rewritten->child() == original->child() &&
                rewritten->grouping_expressions() == original->grouping_expressions(),
                "aggregate output identity, grouping, hint and child survive copying");
            check(rule->apply(rewritten) == rewritten, "already ordinary aggregate is idempotent");
        }
    }
    for (auto total : {std::optional<int64_t>{}, std::optional<int64_t>{2}}) {
        auto call = make<AggregateExpression>(sum, AggregateMode::Complete, true);
        auto original = make<Aggregate>(LogicalPlan::Expressions{},
            Aggregate::AggregateList{make<Alias>(call, "s")}, f.bound(total, 1));
        check(rule->apply(original) == original, "partition-only bound cannot remove aggregate DISTINCT");
    }
    auto call = make<AggregateExpression>(sum, AggregateMode::Complete, true);
    auto original = make<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{make<Alias>(call, "s")}, f.bound(1));
    auto complex = as<Aggregate>(make<SourceBatch>()->execute(sorted(original)));
    check(!cast<const AggregateExpression>(
        cast<const Alias>(complex->aggregate_expressions().at(0))->child())->is_distinct(),
        "source aggregate DISTINCT and global sort removal compose");
    auto large_input = f.bound(2);
    auto global = make<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{make<Alias>(call, "s")}, large_input);
    check(rule->apply(sorted(global)) == global,
        "global aggregate maxRows one removes sort without changing its many-row DISTINCT");
}
void streaming_scope_and_reapply() {
    Fixture f; auto rule=make<OptimizeOneRowPlan>();
    auto configuration = sql::SQLConf::get();
    const auto key = sql::SQLConfModule::get().streaming_optimize_one_row_plan_enabled->key;
    check(!configuration->get_conf(*sql::SQLConfModule::get().streaming_optimize_one_row_plan_enabled),
        "streaming optimization defaults false");
    auto input = f.bound(1, 1, true);
    auto sort = sorted(input);
    auto group = f.grouped(input);
    auto native = lemo::bind_native_sum(*f.connection, f.a);
    auto call = make<AggregateExpression>(native, AggregateMode::Complete, true);
    auto aggregate = make<Aggregate>(LogicalPlan::Expressions{},
        Aggregate::AggregateList{make<Alias>(call, "s")}, input);
    for (const auto &plan : std::vector<LP>{sort, sorted(input, false), group, aggregate})
        check(rule->apply(plan) == plan, "streaming blocks all four branches by default");
    auto enabled = configuration->clone();
    enabled->set_conf_string(key, "true");
    // Fresh plan identities avoid known RuleId negative-cache reuse across conf changes.
    sql::SQLConf::with_existing_conf(enabled, [&] {
        check(rule->apply(sorted(input)) == input, "same rule reads scoped true config at apply time");
        auto partition_only = f.bound({}, 1, true);
        check(rule->apply(sorted(partition_only, false)) == partition_only,
            "enabled partition-only streaming sort returns its original streaming child");
        check(bool(cast<const Project>(rule->apply(f.grouped(input)))),
            "explicit streaming opt-in enables grouping conversion");
        auto fresh = make<Aggregate>(LogicalPlan::Expressions{},
            Aggregate::AggregateList{make<Alias>(call, "s")}, f.bound(1, 1, true));
        auto output = as<Aggregate>(rule->apply(fresh))->aggregate_expressions().at(0);
        check(!cast<const AggregateExpression>(
            cast<const Alias>(output)->child())->is_distinct(),
            "explicit streaming opt-in enables DISTINCT removal");
    });
    auto restored = sorted(f.bound(1, 1, true));
    check(sql::SQLConf::get() == configuration && rule->apply(restored) == restored,
        "scoped opt-in restores default without leaking into later scenarios");
}
}
int main() {
    try {
        lemo::test::initialize_planner_conf();
        d::DuckDB database(nullptr);lemo::execution::PlanningHeapHost heap;
        auto root=heap.export_root([&](PlanningOwnerAccess &){sort_bounds_and_order();auto rows=grouping_and_native_projection(database);distinct_copy_contracts();streaming_scope_and_reapply();return rows;});
        heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto rows=access.borrow(root);Fixture reference(&database);
            check(rows->data() && rows->data()->equals(*reference.data("SELECT 8::INTEGER AS incremented")) &&
                rows->max_rows()==1 && rows->output()[0]->name()=="incremented",
                "Root retains fixed native projection value, type and original output across collection frames");});
        std::cout << "OptimizeOneRowPlan source and native consumer contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
