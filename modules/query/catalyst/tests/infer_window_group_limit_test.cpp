#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "lemo/catalyst/optimizer/infer_window_group_limit.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/catalyst/optimizer/push_down_predicates.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <limits>
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst; namespace d=duckdb;
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F function) {auto access=CurrentAccess::get();return Callback::make(access,captures,function);}
using LP=c::LogicalPlan::Ptr; using Expr=c::Expression::Ptr;
void check(bool value,const char *message) { if(!value) throw std::runtime_error(message); }
auto number(int32_t value) { return make<c::Literal>(d::Value::INTEGER(value)); }
class UnknownRows final : public c::LeafNode {
private:
    using Stored=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<UnknownRows>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output) {return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attributes>::store(access,output)}};}
public:
    UnknownRows(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    std::string node_name() const override { return "UnknownRowsStatisticsFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make<UnknownRows>(output()); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make<UnknownRows>(output()); }
private: PlanningFields<Stored> fields_;
};
struct Fixture {
    d::DuckDB database{nullptr}; lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    std::shared_ptr<d::Connection> connection=lease.get();
    c::AttributePtr a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler{*connection,c::AttributeSeq({a})};
    const std::string source="SELECT * FROM (VALUES (1::INTEGER),(1),(3),(5),(NULL),(9)) t(a)";
    PlanningBorrow<const c::LocalRelation> leaf;
    int next_alias=0;
    Fixture() {
        auto result=connection->Query(source);if(result->HasError()) result->ThrowError();auto chunk=result->Fetch();
        auto data=std::make_shared<lemo::NativeLocalRelationData>(lease,result->GetTypes(),std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
        leaf=make<c::LocalRelation>(c::LogicalPlan::Attributes{a},lemo::catalyst_local_relation_data(data));
        check(leaf->max_rows()==6,"real native LocalRelation six-row bound");
    }
    PlanningBorrow<const c::Window> window(c::RankingWindowKind kind=c::RankingWindowKind::RowNumber,LP child={},bool partitioned=false,bool descending=false) {
        PlanningBorrow<const c::RankingWindowFunction> raw;
        if(kind==c::RankingWindowKind::RowNumber) raw=make<c::RowNumber>();
        else if(kind==c::RankingWindowKind::Rank) raw=make<c::Rank>(c::Expression::Children{a});
        else raw=make<c::DenseRank>(c::Expression::Children{a});
        auto function=lemo::bind_native_ranking_window(*connection,raw);
        auto order=compiler.bind_order(make<c::SortOrder>(a,descending?c::SortDirection::descending():c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
        auto partitions=partitioned?c::Expression::Children{a}:c::Expression::Children{};
        auto frame=cast<const c::WindowFunction>(function)->frame();
        auto spec=make<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
        auto alias=make<c::Alias>(make<c::WindowExpression>(function,spec),"r"+std::to_string(next_alias++));
        return make<c::Window>(c::Window::WindowExpressions{alias},partitions,c::SortOrder::Ordering{order},child?child:leaf);
    }
};
// Test-only direct native consumer for the exact changed operators. It is not
// a production LP compiler; no intermediate SQL, data export or materialization.
d::unique_ptr<d::LogicalOperator> lower(Fixture &f,const LP &plan,uint64_t &next_table) {
    if(auto leaf=cast<const c::LocalRelation>(plan)) {
        check(leaf->fast_equals(*f.leaf),"native fixture accepts only its actual LocalRelation");
        auto statements=f.connection->ExtractStatements(f.source);d::unique_ptr<d::LogicalOperator> result;
        f.connection->context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection->context);planner.CreatePlan(std::move(statements[0]));result=std::move(planner.plan);});return result;
    }
    check(plan->children().size()==1,"native fixture unary domain");
    auto child=lower(f,plan->children()[0],next_table);child->ResolveOperatorTypes();auto bindings=child->GetColumnBindings();
    lemo::CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(plan->children()[0]->output()));
    auto rebase=[&](d::unique_ptr<d::Expression> expression) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));});return expression;
    };
    d::unique_ptr<d::LogicalOperator> result;
    if(auto w=cast<const c::Window>(plan)) {
        auto native=d::make_uniq<d::LogicalWindow>(d::TableIndex(next_table++));
        for(const auto &named:w->window_expressions()) {
            auto alias=cast<const c::Alias>(named);auto expression=cast<const c::WindowExpression>(alias->child());
            auto compiled=rebase(lemo::compile_native_ranking_window_expression(*f.connection,*expression,c::AttributeSeq(w->child()->output())));
            compiled->SetAlias(d::Identifier(alias->name()));native->expressions.push_back(std::move(compiled));
        }result=std::move(native);
    } else if (auto filter = cast<const c::Filter>(plan)) {
        result = d::make_uniq<d::LogicalFilter>(rebase(compiler.compile(filter->condition())));
    } else if(auto s=cast<const c::Sort>(plan)) {
        d::vector<d::BoundOrderByNode> orders;
        for(const auto &order:s->order()) {auto native=compiler.compile_order(*order);native.expression=rebase(std::move(native.expression));orders.push_back(std::move(native));}
        result=d::make_uniq<d::LogicalOrder>(std::move(orders));
    } else if(auto p=cast<const c::Project>(plan)) {
        d::vector<d::unique_ptr<d::Expression>> expressions;for(const auto &e:p->project_list()) expressions.push_back(rebase(compiler.compile(e)));
        result=d::make_uniq<d::LogicalProjection>(d::TableIndex(next_table++),std::move(expressions));
    } else {
        const auto *global=dynamic_cast<const c::GlobalLimit *>(plan.operator->());const auto *local=dynamic_cast<const c::LocalLimit *>(plan.operator->());
        check(global||local,"native fixture only supports changed limit operators");
        auto count=c::IntegerLiteral::unapply(*(global?global->limit_expr():local->limit_expr()));check(bool(count),"native fixture integer limits");
        result=d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(*count),d::BoundLimitNode::ConstantValue(0));
    }
    result->children.push_back(std::move(child));result->ResolveOperatorTypes();return result;
}
std::vector<std::string> execute(Fixture &f,const LP &plan) {
    uint64_t table=1000;auto native=lower(f,plan,table);auto result=f.connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));
    if(result->HasError()) result->ThrowError();result->Complete();std::vector<std::string> rows;
    for(d::idx_t i=0;i<result->RowCount();++i) {std::string row;for(size_t j=0;j<result->GetTypes().size();++j) row+=result->Collection().GetValue(j,i).ToString()+"|";rows.push_back(row);}
    std::sort(rows.begin(),rows.end());return rows;
}
// Native fixture covers Window/Filter/Sort/Limit only; no WindowGroupLimit
// runtime or production native predicate promotion is claimed.
Expr condition(Fixture &f, const PlanningBorrow<const c::Window> &window, int op, int32_t n, bool reverse = false, bool native_types = false) {
    Expr left = window->window_expressions().front()->to_attribute(), right = native_types
        ? make<c::Literal>(d::Value::BIGINT(n)) : number(n);
    if (reverse) std::swap(left,right);
    PlanningBorrow<const c::BinaryComparison> raw;
    if (op == 0) raw = make<c::EqualTo>(left,right);
    else if (op == 1) raw = make<c::LessThan>(left,right);
    else if (op == 2) raw = make<c::LessThanOrEqual>(left,right);
    else if (op == 3) raw = make<c::GreaterThan>(left,right);
    else raw = make<c::GreaterThanOrEqual>(left,right);
    // The fixed-source shape uses IntegerLiteral. Native BIGINT ranking requires
    // BIGINT comparison literals; that type adaptation is a separately recorded gap.
    if (!native_types) return raw;
    return lemo::CatalystExpressionCompiler(*f.connection,c::AttributeSeq(window->output())).bind_comparison(raw);
}
class SourceBatch final : public lemo::execution::SparkOptimizer {
    struct GCArgs {GCBase base;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,Fixture &fixture,c::InferWindowGroupLimitOptions options={},c::OptimizerSettings settings={}) {
        auto configured=configure(fixture,options,std::move(settings));
        return {prepare_optimizer(access,{},{},make<lemo::sql::ExperimentalMethods>(),std::move(configured))};
    }
    static c::OptimizerSettings configure(Fixture &f,c::InferWindowGroupLimitOptions options,c::OptimizerSettings settings) {
        c::OptimizerServices::Arguments native;native.window_group_limit=options;
        using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::AttributePtr>;
        auto captures=Captures{c::qualify_native(f.lease),f.a};
        native.constant_evaluator=closure<c::ConstantEvaluator>(captures,[](PlanningOwnerAccess &,const Captures &captures,const Expr &expression) {
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(captures).get().get(),c::AttributeSeq({std::get<1>(captures)}));return compiler.evaluate_for_folding(expression);
        });
        native.bind_least=closure<c::EliminateLimitsOptions::LeastBinder>(captures,[](PlanningOwnerAccess &,const Captures &captures,const PlanningBorrow<const c::Least> &least) {
            return lemo::bind_native_least(*std::get<0>(captures).get().get(),least);
        });
        settings.services=make<c::OptimizerServices>(std::move(native));return settings;
    }
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SparkOptimizer(access,std::move(args.base)) {}
    std::vector<Batch> default_batches() const override {return {infer_window_group_limit_batch()};}
    using c::Optimizer::batches;
};
class SizedFunction final : public c::LeafLike<c::Expression>, public c::SizeBasedWindowFunction, public c::RankLike {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;PreparedPartitionSize size;};friend struct NodeFactory<SizedFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access,c::AttributePtr n=default_partition_size()) {
        return {capture_origin(),prepare_children(access,{}),prepare_partition_size(access,n)};
    }
public:
    SizedFunction(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafLike(access,std::move(args.origin),std::move(args.children)),SizeBasedWindowFunction(std::move(args.size)) {}
    void Trace(cppgc::Visitor *v) const override {LeafLike::Trace(v);SizeBasedWindowFunction::Trace(v);RankLike::Trace(v);}
    PlanningBorrow<const c::RankLike> with_order(const Children &) const override {return make<SizedFunction>(n());}
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "SizedWindowClassificationFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return make<SizedFunction>(n()); }
    bool same_parameters(const c::Expression &other) const override { return n()->semantic_equals(*dynamic_cast<const SizedFunction &>(other).n()); }
    size_t parameter_hash() const override { return n()->semantic_hash(); }
};
void extraction() {
    Fixture f; auto rule=make<c::InferWindowGroupLimit>(); auto w = f.window(); auto attr=w->window_expressions()[0]->to_attribute();
    for (const auto &p: std::vector<std::pair<int,bool>>{{0,false},{0,true},{1,false},{3,true},{2,false},{4,true}}) {
        auto e=condition(f,w,p.first,5,p.second); check(rule->extract_limits(e,attr)==(p.first==1||p.first==3?4:5), "all six source literal-comparison orientations");
    }
    auto conjunction=make<c::And>(condition(f,w,2,4),condition(f,w,0,2));
    check(rule->extract_limits(conjunction,attr)==2,"minimum across conjuncts");
    check(!rule->extract_limits(make<c::Or>(condition(f,w,0,2),condition(f,w,0,3)),attr),"OR is not conjunctive eligibility");
    check(!rule->extract_limits(condition(f,w,3,2),attr),"lower bound cannot infer upper bound");
    check(rule->extract_limits(condition(f,w,1,std::numeric_limits<int32_t>::min()),attr)==std::numeric_limits<int32_t>::max(),"Scala Int decrement wraps without C++ UB");
    auto impostor=make<c::AttributeReference>(attr->name(),attr->data_type());
    check(!rule->extract_limits(condition(f,w,0,2),impostor),"same display name cannot replace ExprId identity");
    auto renamed=cast<const c::Attribute>(attr->with_name("different_display_name"));
    check(rule->extract_limits(condition(f,w,0,2),renamed)==2,"semantic attribute identity is not display name");
    check(!rule->extract_limits(make<c::EqualTo>(attr,make<c::Literal>(d::Value::BIGINT(2))),attr),"BIGINT is not IntegerLiteral");
}
void shapes() {
    Fixture f; auto rule=make<c::InferWindowGroupLimit>();
    {
        auto access = CurrentAccess::get();
        c::InferWindowGroupLimitOptions options;
        options.backend = lemo::make_native_window_functions_backend(access, f.lease);
        auto native = make<c::InferWindowGroupLimit>(options);
        auto window = f.window(c::RankingWindowKind::RowNumber, {}, true);
        auto rank = window->window_expressions()[0]->to_attribute();
        auto bound = make<c::Literal>(d::Value::BIGINT(3));
        for (const auto &predicate : c::Expression::Children{
                make<c::LessThan>(rank, bound), make<c::GreaterThan>(bound, rank)}) {
            auto input = make<c::Filter>(predicate, window);
            auto filtered = cast<const c::Filter>(native->apply(input));
            auto retained = cast<const c::Window>(filtered->child());
            auto group = cast<const c::WindowGroupLimit>(retained->child());
            check(group && group->limit() == 2 && filtered->condition() == predicate,
                "strict native BIGINT bound must decrement once and retain the original filter");
            check(rule->apply(input) == input, "native BIGINT adaptation requires the native backend");
        }
    }
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
        auto window=f.window(kind,{},true); auto input=make<c::Filter>(condition(f,window,2,2),window);
        auto out=cast<const c::Filter>(rule->apply(input)); auto rewritten=cast<const c::Window>(out->child());
        auto group=cast<const c::WindowGroupLimit>(rewritten->child());
        check(group && group->limit()==2 && group->partition_spec()==window->partition_spec() && group->order_spec()==window->order_spec() && group->child()==window->child(),"source group limit keeps specs and child");
        check(rewritten->window_expressions()==window->window_expressions() && out->condition()==input->condition(),"all outputs and original filter preserved");
        check(rule->apply(out)==out,"do not duplicate an immediate WindowGroupLimit");
        check(make<c::InferWindowGroupLimit>(c::InferWindowGroupLimitOptions{-1,100})->apply(input)==input,"source disabled threshold");
        check(make<c::InferWindowGroupLimit>(c::InferWindowGroupLimitOptions{1,100})->apply(input)==input,"group threshold boundary");
        auto negative=make<c::Filter>(condition(f,window,2,0),window);
        auto empty=cast<const c::LocalRelation>(rule->apply(negative));check(empty && empty->same_output(*negative) && empty->max_rows()==0,"nonpositive inferred limit creates original-schema empty relation");
        auto large=make<c::Filter>(condition(f,window,2,6),window);check(rule->apply(large)==large,"child maxRows equal to limit blocks insertion");
    }
    auto unknown=f.window(c::RankingWindowKind::Rank,make<UnknownRows>(c::LogicalPlan::Attributes{f.a}),true);
    auto unknown_input=make<c::Filter>(condition(f,unknown,2,2),unknown);auto unknown_out=cast<const c::Filter>(rule->apply(unknown_input));auto unknown_window=cast<const c::Window>(unknown_out->child());check(cast<const c::WindowGroupLimit>(unknown_window->child())!=nullptr,"unknown maxRows follows source forall eligibility");
    auto streaming_leaf=make<c::LocalRelation>(f.leaf->output(),f.leaf->data(),true);auto streaming=f.window(c::RankingWindowKind::Rank,streaming_leaf,true);auto streaming_filter=make<c::Filter>(condition(f,streaming,2,0),streaming);auto streaming_empty=cast<const c::LocalRelation>(rule->apply(streaming_filter));check(streaming_empty && streaming_empty->is_streaming() && streaming_empty->same_output(*streaming_filter),"source empty branch retains streaming/schema metadata only, no streaming runtime claim");
    auto global=f.window();auto input=make<c::Filter>(condition(f,global,2,2),global);
    auto top=cast<const c::Filter>(make<c::InferWindowGroupLimit>(c::InferWindowGroupLimitOptions{1000,3})->apply(input));check(cast<const c::GlobalLimit>(top->child())!=nullptr,"unpartitioned RowNumber uses Limit when strictly below top-K threshold");
    auto tied=cast<const c::Filter>(make<c::InferWindowGroupLimit>(c::InferWindowGroupLimitOptions{1000,2})->apply(input));auto tw=cast<const c::Window>(tied->child());check(tw && cast<const c::WindowGroupLimit>(tw->child()),"top-K threshold equality uses group limit");
    auto rn=f.window(c::RankingWindowKind::RowNumber,{},true), rank=f.window(c::RankingWindowKind::Rank,{},true);auto expressions=rank->window_expressions();const auto rn_expressions=rn->window_expressions();expressions.insert(expressions.end(),rn_expressions.begin(),rn_expressions.end());
    auto mixed=make<c::Window>(expressions,rn->partition_spec(),rn->order_spec(),f.leaf);
    auto cmp=[&](c::AttributePtr attr,int n){return make<c::LessThanOrEqual>(attr,number(n));};
    auto predicates=make<c::And>(cmp(expressions[0]->to_attribute(),1),cmp(expressions[1]->to_attribute(),3));auto filtered=make<c::Filter>(predicates,mixed);auto selected=cast<const c::Filter>(rule->apply(filtered));auto selected_window=cast<const c::Window>(selected->child());auto selected_group=cast<const c::WindowGroupLimit>(selected_window->child());
    check(selected_group && selected_group->limit()==3 && dynamic_cast<const c::RowNumber *>(selected_group->rank_like_function().operator->()),"prefer RowNumber before smaller Rank limit");
    auto count_function=lemo::bind_native_count(*f.connection,f.a)->to_aggregate_expression();auto expanding_spec=make<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>()));auto with_count=rn->window_expressions();with_count.push_back(make<c::Alias>(make<c::WindowExpression>(count_function,expanding_spec),"count"));auto mixed_count=make<c::Window>(with_count,rn->partition_spec(),rn->order_spec(),f.leaf);auto count_filter=make<c::Filter>(condition(f,rn,2,2),mixed_count);check(rule->apply(count_filter)!=count_filter,"non-size-based expanding aggregate does not disqualify rank candidate");
    auto sized=make<SizedFunction>();auto copied=cast<const SizedFunction>(sized->clone());check(dynamic_cast<const c::WindowFunction *>(sized.operator->()) != nullptr,"RankLike plus SizeBased has one source window-function base");check(copied->n()==sized->n() && !sized->n()->nullable() && sized->n()->name()=="window__partition__size","size-based field captures driver attribute identity across copy");
    auto spec=make<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),sized->frame());auto with_size=rn->window_expressions();with_size.push_back(make<c::Alias>(make<c::WindowExpression>(sized,spec),"partition_size_fixture"));auto blocked=make<c::Window>(with_size,rn->partition_spec(),rn->order_spec(),f.leaf);auto cannot=make<c::Filter>(condition(f,rn,2,2),blocked);check(rule->apply(cannot)==cannot,"SPARK-46941 size-based function blocks whole Window");
    auto no_order=make<c::Window>(rn->window_expressions(),rn->partition_spec(),c::SortOrder::Ordering{},f.leaf);auto no_sort=make<c::Filter>(condition(f,rn,2,2),no_order);check(rule->apply(no_sort)==no_sort,"nonempty order is mandatory");
    auto range=make<c::SpecifiedWindowFrame>(c::RangeFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());auto func=cast<const c::WindowExpression>(cast<const c::Alias>(rn->window_expressions()[0])->child())->window_function();auto range_spec=make<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),range);auto bad=make<c::Window>(c::Window::WindowExpressions{make<c::Alias>(make<c::WindowExpression>(func,range_spec),"range")},rn->partition_spec(),rn->order_spec(),f.leaf);auto wrong=make<c::Filter>(condition(f,bad,2,2),bad);check(rule->apply(wrong)==wrong,"exact ROWS expanding frame required");
}
void native_and_batch() {
    Fixture f;auto rule=make<c::InferWindowGroupLimit>();
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) for(bool partitioned:{false,true}) {
        auto window=f.window(kind,{},partitioned);auto filter=make<c::Filter>(condition(f,window,2,2,false,true),window);
        check(rule->apply(filter)==filter,"native BIGINT predicate conservatively stays outside source IntegerLiteral domain");
        const std::string function=kind==c::RankingWindowKind::RowNumber?"ROW_NUMBER":kind==c::RankingWindowKind::Rank?"RANK":"DENSE_RANK";
        auto expected=f.connection->Query("SELECT * FROM (SELECT a, "+function+"() OVER ("+(partitioned?std::string("PARTITION BY a "):std::string{})+"ORDER BY a ASC NULLS LAST) AS r FROM ("+f.source+") src) ranked WHERE r <= 2");
        if(expected->HasError())expected->ThrowError();expected->Complete();std::vector<std::string> rows;
        for(d::idx_t i=0;i<expected->RowCount();++i){std::string row;for(size_t j=0;j<expected->GetTypes().size();++j)row+=expected->Collection().GetValue(j,i).ToString()+"|";rows.push_back(row);}std::sort(rows.begin(),rows.end());
        check(execute(f,filter)==rows,"native BIGINT predicate retains independent SQL ranking result bags with NULL and duplicates");
    }
    c::OptimizerSettings settings;settings.rule_executor.testing=true;auto batch=make<SourceBatch>(f,c::InferWindowGroupLimitOptions{},settings);auto list=batch->default_batches();check(list.size()==1 && list[0].name=="Infer window group limit" && list[0].strategy.kind==SourceBatch::Strategy::Kind::Once && list[0].rules.size()==5,"full source SparkOptimizer five-rule Once group");
    const std::vector<std::string> expected_prefix{"1|1|", "1|2|"};
    auto window=f.window();auto original=make<c::Filter>(condition(f,window,2,2,false,true),window);auto optimized=batch->execute(original);
    check(execute(f,original)==expected_prefix && execute(f,optimized)==expected_prefix,"complete source batch preserves fixed RowNumber prefix under native BIGINT filter");
    auto bounded=c::Limit::apply(number(2),f.window());auto reduced=batch->execute(bounded);
    check(!reduced->fast_equals(*bounded) && execute(f,bounded)==expected_prefix && execute(f,reduced)==expected_prefix,"complete source five-rule Once batch executes real limit-through-window native rewrite");
    c::InferWindowGroupLimitOptions captured_options;
    captured_options.top_k_sort_fallback_threshold=3;
    auto captured=make<SourceBatch>(f,captured_options,settings);
    captured_options.top_k_sort_fallback_threshold=2;
    auto captured_input=c::Limit::apply(number(2),f.window());
    auto captured_result=captured->execute(captured_input);
    check(captured_result->exists([](const LP &p){return bool(cast<const c::Sort>(p));}) &&
        execute(f,captured_result)==expected_prefix,
        "whole window batch retains its nondefault captured Top-K threshold and native result");
    auto boundary=make<SourceBatch>(f,captured_options,settings);
    auto boundary_input=c::Limit::apply(number(2),f.window());
    auto boundary_result=boundary->execute(boundary_input);
    check(!boundary_result->exists([](const LP &p){return bool(cast<const c::Sort>(p));}) &&
        execute(f,boundary_result)==expected_prefix,
        "whole window batch preserves the strict Top-K threshold boundary on an independent plan");
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto excluding=make<SourceBatch>(f,c::InferWindowGroupLimitOptions{},settings);auto effective=excluding->batches();check(effective.size()==1 && effective[0].rules.size()==4 && std::none_of(effective[0].rules.begin(),effective[0].rules.end(),[](const auto &rule){return rule->rule_name()=="org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit";}),"actual source batch removes optional inference rule");auto excluded=excluding->execute(original);check(excluded->fast_equals(*original) && execute(f,excluded)==expected_prefix,"optional exclusion keeps legal uninferred native plan");
        });
    }
}
void on_demand_ownership(lemo::execution::PlanningHeapHost &heap) {
    for(const size_t index:{0u,4u}) {
        std::weak_ptr<d::Connection> lifetime;
        auto root=heap.export_root([&](PlanningOwnerAccess &access) {
            Fixture f;
            lifetime=f.connection;
            c::InferWindowGroupLimitOptions options;
            options.backend=lemo::make_native_window_functions_backend(access,f.lease);
            auto optimizer=make<SourceBatch>(f,options);
            auto batch=optimizer->default_batches();
            return batch[0].rules.at(index);
        });
        heap.collect();
        check(!lifetime.expired(),"selected actual window batch rule retains its native dependency after optimizer collection");
        heap.invoke([&](PlanningOwnerAccess &access) {
            auto rule=access.borrow(root);
            if(index==0) {
                auto input=make<c::OneRowRelation>();
                check(rule->apply(input)==input,"retained window inference rule keeps its legal inapplicable path");
            } else {
                auto expression=make<c::IsNull>(make<c::Literal>(d::Value(d::LogicalType::INTEGER)));
                auto input=make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression,"is_null")},make<c::OneRowRelation>());
                auto result=cast<const c::Project>(rule->apply(input));
                auto alias=result ? cast<const c::Alias>(result->project_list()[0]) : PlanningBorrow<const c::Alias>{};
                auto value=alias ? cast<const c::Literal>(alias->child()) : PlanningBorrow<const c::Literal>{};
                check(value && value->value()==d::Value::BOOLEAN(true),"retained actual window batch constant folder invokes native evaluation");
            }
        });
        root={};heap.collect();
        check(lifetime.expired(),"last actual window batch rule root releases its native dependency");
    }
}

}

TEST(CatalystInferWindowGroupLimit, Extraction) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        extraction();
    });
}

TEST(CatalystInferWindowGroupLimit, Shapes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        shapes();
    });
}

TEST(CatalystInferWindowGroupLimit, NativeAndBatch) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        native_and_batch();
    });
}

TEST(CatalystInferWindowGroupLimit, OnDemandBatchOwnershipAcrossCollection) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    on_demand_ownership(heap);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
