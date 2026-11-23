#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "cspark/catalyst/optimizer/infer_window_group_limit.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/catalyst/optimizer/push_down_predicates.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <limits>
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/optimizer/eliminate_limits.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_least.hpp"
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
#include <iostream>
namespace {
namespace c=cspark::catalyst; namespace d=duckdb;
using LP=c::LogicalPlan::Ptr; using Expr=c::Expression::Ptr;
void check(bool value,const char *message) { if(!value) throw std::runtime_error(message); }
auto number(int32_t value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); }
class UnknownRows final : public c::LeafNode {
public:
    explicit UnknownRows(Attributes output):output_(std::move(output)) {}
    Attributes output() const override { return output_; }
    std::string node_name() const override { return "UnknownRowsStatisticsFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<UnknownRows>(output_); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UnknownRows>(output_); }
private: const Attributes output_;
};
struct Fixture {
    d::DuckDB database{nullptr}; std::shared_ptr<d::Connection> connection=std::make_shared<d::Connection>(database);
    c::AttributePtr a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler{*connection,c::AttributeSeq({a})};
    const std::string source="SELECT * FROM (VALUES (1::INTEGER),(1),(3),(5),(NULL),(9)) t(a)";
    std::shared_ptr<const c::LocalRelation> leaf;
    int next_alias=0;
    Fixture() {
        auto result=connection->Query(source);if(result->HasError()) result->ThrowError();auto chunk=result->Fetch();
        auto data=std::make_shared<cspark::NativeLocalRelationData>(connection,result->GetTypes(),std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
        leaf=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a},cspark::catalyst_local_relation_data(data));
        check(leaf->max_rows()==6,"real native LocalRelation six-row bound");
    }
    std::shared_ptr<const c::Window> window(c::RankingWindowKind kind=c::RankingWindowKind::RowNumber,LP child={},bool partitioned=false,bool descending=false) {
        std::shared_ptr<const c::RankingWindowFunction> raw;
        if(kind==c::RankingWindowKind::RowNumber) raw=std::make_shared<c::RowNumber>();
        else if(kind==c::RankingWindowKind::Rank) raw=std::make_shared<c::Rank>(c::Expression::Children{a});
        else raw=std::make_shared<c::DenseRank>(c::Expression::Children{a});
        auto function=cspark::bind_native_ranking_window(*connection,raw);
        auto order=compiler.bind_order(std::make_shared<c::SortOrder>(a,descending?c::SortDirection::descending():c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
        auto partitions=partitioned?c::Expression::Children{a}:c::Expression::Children{};
        auto frame=std::dynamic_pointer_cast<const c::WindowFunction>(function)->frame();
        auto spec=std::make_shared<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
        auto alias=std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(function,spec),"r"+std::to_string(next_alias++));
        return std::make_shared<c::Window>(c::Window::WindowExpressions{alias},partitions,c::SortOrder::Ordering{order},child?child:leaf);
    }
};
// Test-only direct native consumer for the exact changed operators. It is not
// a production LP compiler; no intermediate SQL, data export or materialization.
d::unique_ptr<d::LogicalOperator> lower(Fixture &f,const LP &plan,uint64_t &next_table) {
    if(auto leaf=std::dynamic_pointer_cast<const c::LocalRelation>(plan)) {
        check(leaf->fast_equals(*f.leaf),"native fixture accepts only its actual LocalRelation");
        auto statements=f.connection->ExtractStatements(f.source);d::unique_ptr<d::LogicalOperator> result;
        f.connection->context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection->context);planner.CreatePlan(std::move(statements[0]));result=std::move(planner.plan);});return result;
    }
    check(plan->children().size()==1,"native fixture unary domain");
    auto child=lower(f,plan->children()[0],next_table);child->ResolveOperatorTypes();auto bindings=child->GetColumnBindings();
    cspark::CatalystExpressionCompiler compiler(*f.connection,c::AttributeSeq(plan->children()[0]->output()));
    auto rebase=[&](d::unique_ptr<d::Expression> expression) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));});return expression;
    };
    d::unique_ptr<d::LogicalOperator> result;
    if(auto w=std::dynamic_pointer_cast<const c::Window>(plan)) {
        auto native=d::make_uniq<d::LogicalWindow>(d::TableIndex(next_table++));
        for(const auto &named:w->window_expressions()) {
            auto alias=std::dynamic_pointer_cast<const c::Alias>(named);auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
            auto compiled=rebase(cspark::compile_native_ranking_window_expression(*f.connection,*expression,c::AttributeSeq(w->child()->output())));
            compiled->SetAlias(d::Identifier(alias->name()));native->expressions.push_back(std::move(compiled));
        }result=std::move(native);
    } else if (auto filter = std::dynamic_pointer_cast<const c::Filter>(plan)) {
        result = d::make_uniq<d::LogicalFilter>(rebase(compiler.compile(filter->condition())));
    } else if(auto s=std::dynamic_pointer_cast<const c::Sort>(plan)) {
        d::vector<d::BoundOrderByNode> orders;
        for(const auto &order:s->order()) {auto native=compiler.compile_order(*order);native.expression=rebase(std::move(native.expression));orders.push_back(std::move(native));}
        result=d::make_uniq<d::LogicalOrder>(std::move(orders));
    } else if(auto p=std::dynamic_pointer_cast<const c::Project>(plan)) {
        d::vector<d::unique_ptr<d::Expression>> expressions;for(const auto &e:p->project_list()) expressions.push_back(rebase(compiler.compile(e)));
        result=d::make_uniq<d::LogicalProjection>(d::TableIndex(next_table++),std::move(expressions));
    } else {
        const auto *global=dynamic_cast<const c::GlobalLimit *>(plan.get());const auto *local=dynamic_cast<const c::LocalLimit *>(plan.get());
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
Expr condition(Fixture &f, const std::shared_ptr<const c::Window> &window, int op, int32_t n, bool reverse = false, bool native_types = false) {
    Expr left = window->window_expressions().front()->to_attribute(), right = native_types
        ? std::make_shared<c::Literal>(d::Value::BIGINT(n)) : number(n);
    if (reverse) std::swap(left,right);
    std::shared_ptr<const c::BinaryComparison> raw;
    if (op == 0) raw = std::make_shared<c::EqualTo>(left,right);
    else if (op == 1) raw = std::make_shared<c::LessThan>(left,right);
    else if (op == 2) raw = std::make_shared<c::LessThanOrEqual>(left,right);
    else if (op == 3) raw = std::make_shared<c::GreaterThan>(left,right);
    else raw = std::make_shared<c::GreaterThanOrEqual>(left,right);
    // The fixed-source shape uses IntegerLiteral. Native BIGINT ranking requires
    // BIGINT comparison literals; that type adaptation is a separately recorded gap.
    if (!native_types) return raw;
    return cspark::CatalystExpressionCompiler(*f.connection,c::AttributeSeq(window->output())).bind_comparison(raw);
}
class SourceBatch final : public cspark::execution::SparkOptimizer {
public:
    explicit SourceBatch(Fixture &fixture, c::InferWindowGroupLimitOptions options = {}, c::OptimizerSettings settings = {})
        : SparkOptimizer(nullptr,nullptr,std::make_shared<cspark::sql::ExperimentalMethods>(), configure(fixture,options,std::move(settings))) {}
    std::vector<Batch> default_batches() const override { return {infer_window_group_limit_batch()}; }
    using c::Optimizer::batches;
private:
    static c::OptimizerSettings configure(Fixture &f, c::InferWindowGroupLimitOptions options, c::OptimizerSettings settings) {
        auto native = std::make_shared<c::OptimizerServices>(); native->window_group_limit = options;
        native->constant_evaluator = [&f](const Expr &expression) { return f.compiler.evaluate_for_folding(expression); };
        native->bind_least = [&f](const std::shared_ptr<const c::Least> &least) { return cspark::bind_native_least(*f.connection,least); };
        settings.services = std::move(native); return settings;
    }
};
class SizedFunction final : public c::LeafLike<c::Expression>, public c::SizeBasedWindowFunction, public c::RankLike {
public:
    explicit SizedFunction(c::AttributePtr n = default_partition_size()) : LeafLike(Children{}), SizeBasedWindowFunction(std::move(n)) {}
    std::shared_ptr<const c::RankLike> with_order(const Children &) const override { return std::make_shared<SizedFunction>(n()); }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "SizedWindowClassificationFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return std::make_shared<SizedFunction>(n()); }
    bool same_parameters(const c::Expression &other) const override { return n()->semantic_equals(*dynamic_cast<const SizedFunction &>(other).n()); }
    size_t parameter_hash() const override { return n()->semantic_hash(); }
};
void extraction() {
    Fixture f; c::InferWindowGroupLimit rule; auto w = f.window(); auto attr=w->window_expressions()[0]->to_attribute();
    for (const auto &p: std::vector<std::pair<int,bool>>{{0,false},{0,true},{1,false},{3,true},{2,false},{4,true}}) {
        auto e=condition(f,w,p.first,5,p.second); check(rule.extract_limits(e,attr)==(p.first==1||p.first==3?4:5), "all six source literal-comparison orientations");
    }
    auto conjunction=std::make_shared<c::And>(condition(f,w,2,4),condition(f,w,0,2));
    check(rule.extract_limits(conjunction,attr)==2,"minimum across conjuncts");
    check(!rule.extract_limits(std::make_shared<c::Or>(condition(f,w,0,2),condition(f,w,0,3)),attr),"OR is not conjunctive eligibility");
    check(!rule.extract_limits(condition(f,w,3,2),attr),"lower bound cannot infer upper bound");
    check(rule.extract_limits(condition(f,w,1,std::numeric_limits<int32_t>::min()),attr)==std::numeric_limits<int32_t>::max(),"Scala Int decrement wraps without C++ UB");
    auto impostor=std::make_shared<c::AttributeReference>(attr->name(),attr->data_type());
    check(!rule.extract_limits(condition(f,w,0,2),impostor),"same display name cannot replace ExprId identity");
    auto renamed=std::dynamic_pointer_cast<const c::Attribute>(attr->with_name("different_display_name"));
    check(rule.extract_limits(condition(f,w,0,2),renamed)==2,"semantic attribute identity is not display name");
    check(!rule.extract_limits(std::make_shared<c::EqualTo>(attr,std::make_shared<c::Literal>(d::Value::BIGINT(2))),attr),"BIGINT is not IntegerLiteral");
}
void shapes() {
    Fixture f; c::InferWindowGroupLimit rule;
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
        auto window=f.window(kind,{},true); auto input=std::make_shared<c::Filter>(condition(f,window,2,2),window);
        auto out=std::dynamic_pointer_cast<const c::Filter>(rule.apply(input)); auto rewritten=std::dynamic_pointer_cast<const c::Window>(out->child());
        auto group=std::dynamic_pointer_cast<const c::WindowGroupLimit>(rewritten->child());
        check(group && group->limit()==2 && group->partition_spec()==window->partition_spec() && group->order_spec()==window->order_spec() && group->child()==window->child(),"source group limit keeps specs and child");
        check(rewritten->window_expressions()==window->window_expressions() && out->condition()==input->condition(),"all outputs and original filter preserved");
        check(rule.apply(out)==out,"do not duplicate an immediate WindowGroupLimit");
        check(c::InferWindowGroupLimit({-1,100}).apply(input)==input,"source disabled threshold");
        check(c::InferWindowGroupLimit({1,100}).apply(input)==input,"group threshold boundary");
        auto negative=std::make_shared<c::Filter>(condition(f,window,2,0),window);
        auto empty=std::dynamic_pointer_cast<const c::LocalRelation>(rule.apply(negative));check(empty && empty->same_output(*negative) && empty->max_rows()==0,"nonpositive inferred limit creates original-schema empty relation");
        auto large=std::make_shared<c::Filter>(condition(f,window,2,6),window);check(rule.apply(large)==large,"child maxRows equal to limit blocks insertion");
    }
    auto unknown=f.window(c::RankingWindowKind::Rank,std::make_shared<UnknownRows>(c::LogicalPlan::Attributes{f.a}),true);
    auto unknown_input=std::make_shared<c::Filter>(condition(f,unknown,2,2),unknown);auto unknown_out=std::dynamic_pointer_cast<const c::Filter>(rule.apply(unknown_input));auto unknown_window=std::dynamic_pointer_cast<const c::Window>(unknown_out->child());check(std::dynamic_pointer_cast<const c::WindowGroupLimit>(unknown_window->child())!=nullptr,"unknown maxRows follows source forall eligibility");
    auto streaming_leaf=std::make_shared<c::LocalRelation>(f.leaf->output(),f.leaf->data(),true);auto streaming=f.window(c::RankingWindowKind::Rank,streaming_leaf,true);auto streaming_filter=std::make_shared<c::Filter>(condition(f,streaming,2,0),streaming);auto streaming_empty=std::dynamic_pointer_cast<const c::LocalRelation>(rule.apply(streaming_filter));check(streaming_empty && streaming_empty->is_streaming() && streaming_empty->same_output(*streaming_filter),"source empty branch retains streaming/schema metadata only, no streaming runtime claim");
    auto global=f.window();auto input=std::make_shared<c::Filter>(condition(f,global,2,2),global);
    auto top=std::dynamic_pointer_cast<const c::Filter>(c::InferWindowGroupLimit({1000,3}).apply(input));check(std::dynamic_pointer_cast<const c::GlobalLimit>(top->child())!=nullptr,"unpartitioned RowNumber uses Limit when strictly below top-K threshold");
    auto tied=std::dynamic_pointer_cast<const c::Filter>(c::InferWindowGroupLimit({1000,2}).apply(input));auto tw=std::dynamic_pointer_cast<const c::Window>(tied->child());check(tw && std::dynamic_pointer_cast<const c::WindowGroupLimit>(tw->child()),"top-K threshold equality uses group limit");
    auto rn=f.window(c::RankingWindowKind::RowNumber,{},true), rank=f.window(c::RankingWindowKind::Rank,{},true);auto expressions=rank->window_expressions();expressions.insert(expressions.end(),rn->window_expressions().begin(),rn->window_expressions().end());
    auto mixed=std::make_shared<c::Window>(expressions,rn->partition_spec(),rn->order_spec(),f.leaf);
    auto cmp=[&](c::AttributePtr attr,int n){return std::make_shared<c::LessThanOrEqual>(attr,number(n));};
    auto predicates=std::make_shared<c::And>(cmp(expressions[0]->to_attribute(),1),cmp(expressions[1]->to_attribute(),3));auto filtered=std::make_shared<c::Filter>(predicates,mixed);auto selected=std::dynamic_pointer_cast<const c::Filter>(rule.apply(filtered));auto selected_window=std::dynamic_pointer_cast<const c::Window>(selected->child());auto selected_group=std::dynamic_pointer_cast<const c::WindowGroupLimit>(selected_window->child());
    check(selected_group && selected_group->limit()==3 && dynamic_cast<const c::RowNumber *>(selected_group->rank_like_function().get()),"prefer RowNumber before smaller Rank limit");
    auto count_function=cspark::bind_native_count(*f.connection,f.a)->to_aggregate_expression();auto expanding_spec=std::make_shared<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>()));auto with_count=rn->window_expressions();with_count.push_back(std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(count_function,expanding_spec),"count"));auto mixed_count=std::make_shared<c::Window>(with_count,rn->partition_spec(),rn->order_spec(),f.leaf);auto count_filter=std::make_shared<c::Filter>(condition(f,rn,2,2),mixed_count);check(rule.apply(count_filter)!=count_filter,"non-size-based expanding aggregate does not disqualify rank candidate");
    auto sized=std::make_shared<SizedFunction>();auto copied=std::dynamic_pointer_cast<const SizedFunction>(sized->clone());check(dynamic_cast<const c::WindowFunction *>(sized.get()) != nullptr,"RankLike plus SizeBased has one source window-function base");check(copied->n()==sized->n() && !sized->n()->nullable() && sized->n()->name()=="window__partition__size","size-based field captures driver attribute identity across copy");
    auto spec=std::make_shared<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),sized->frame());auto with_size=rn->window_expressions();with_size.push_back(std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(sized,spec),"partition_size_fixture"));auto blocked=std::make_shared<c::Window>(with_size,rn->partition_spec(),rn->order_spec(),f.leaf);auto cannot=std::make_shared<c::Filter>(condition(f,rn,2,2),blocked);check(rule.apply(cannot)==cannot,"SPARK-46941 size-based function blocks whole Window");
    auto no_order=std::make_shared<c::Window>(rn->window_expressions(),rn->partition_spec(),c::SortOrder::Ordering{},f.leaf);auto no_sort=std::make_shared<c::Filter>(condition(f,rn,2,2),no_order);check(rule.apply(no_sort)==no_sort,"nonempty order is mandatory");
    auto range=std::make_shared<c::SpecifiedWindowFrame>(c::RangeFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());auto func=std::dynamic_pointer_cast<const c::WindowExpression>(std::dynamic_pointer_cast<const c::Alias>(rn->window_expressions()[0])->child())->window_function();auto range_spec=std::make_shared<c::WindowSpecDefinition>(rn->partition_spec(),rn->order_spec(),range);auto bad=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(func,range_spec),"range")},rn->partition_spec(),rn->order_spec(),f.leaf);auto wrong=std::make_shared<c::Filter>(condition(f,bad,2,2),bad);check(rule.apply(wrong)==wrong,"exact ROWS expanding frame required");
}
void native_and_batch() {
    Fixture f;c::InferWindowGroupLimit rule;
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) for(bool partitioned:{false,true}) {
        auto window=f.window(kind,{},partitioned);auto filter=std::make_shared<c::Filter>(condition(f,window,2,2,false,true),window);
        check(rule.apply(filter)==filter,"native BIGINT predicate conservatively stays outside source IntegerLiteral domain");
        const std::string function=kind==c::RankingWindowKind::RowNumber?"ROW_NUMBER":kind==c::RankingWindowKind::Rank?"RANK":"DENSE_RANK";
        auto expected=f.connection->Query("SELECT * FROM (SELECT a, "+function+"() OVER ("+(partitioned?std::string("PARTITION BY a "):std::string{})+"ORDER BY a ASC NULLS LAST) AS r FROM ("+f.source+") src) ranked WHERE r <= 2");
        if(expected->HasError())expected->ThrowError();expected->Complete();std::vector<std::string> rows;
        for(d::idx_t i=0;i<expected->RowCount();++i){std::string row;for(size_t j=0;j<expected->GetTypes().size();++j)row+=expected->Collection().GetValue(j,i).ToString()+"|";rows.push_back(row);}std::sort(rows.begin(),rows.end());
        check(execute(f,filter)==rows,"native BIGINT predicate retains independent SQL ranking result bags with NULL and duplicates");
    }
    c::OptimizerSettings settings;settings.rule_executor.testing=true;SourceBatch batch(f,{},settings);auto list=batch.default_batches();check(list.size()==1 && list[0].name=="Infer window group limit" && list[0].strategy.kind==SourceBatch::Strategy::Kind::Once && list[0].rules.size()==5,"full source SparkOptimizer five-rule Once group");
    auto window=f.window();auto original=std::make_shared<c::Filter>(condition(f,window,2,2,false,true),window);auto optimized=batch.execute(original);check(execute(f,original)==execute(f,optimized),"complete source batch accepts qualified native BIGINT filter without fabricating inference");
    auto bounded=c::Limit::apply(number(2),f.window());auto reduced=batch.execute(bounded);
    check(!reduced->fast_equals(*bounded) && execute(f,bounded)==execute(f,reduced),"complete source five-rule Once batch executes real limit-through-window native rewrite");
    {
        auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
        cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            SourceBatch excluding(f,{},settings);auto effective=excluding.batches();check(effective.size()==1 && effective[0].rules.size()==4 && std::none_of(effective[0].rules.begin(),effective[0].rules.end(),[](const auto &rule){return rule->rule_name()=="org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit";}),"actual source batch removes optional inference rule");auto excluded=excluding.execute(original);check(excluded->fast_equals(*original) && execute(f,excluded)==execute(f,original),"optional exclusion keeps legal uninferred native plan");
        });
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{extraction();shapes();native_and_batch();}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}return 0;}
