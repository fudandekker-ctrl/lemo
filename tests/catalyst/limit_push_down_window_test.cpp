#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/limit_push_down_through_window.hpp"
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
// A negative classification fixture, not a migrated PercentRank/NTile or a
// callable. A source RowNumberLike subtype is not necessarily RowNumber.
class OtherRowNumberLike final : public c::LeafLike<c::RowNumberLike> {
public:
    explicit OtherRowNumberLike(c::RankingWindowFunction::Definition definition):LeafLike(Children{},std::move(definition)) {}
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    std::string node_name() const override { return "OtherRowNumberLikeFixture"; }
protected:
    Ptr copy_with_children(Children) const override { return std::make_shared<OtherRowNumberLike>(definition()); }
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
class SourceBatch final : public c::Optimizer {
public:
    SourceBatch(Fixture &fixture,int32_t threshold=100,c::OptimizerSettings settings={}):Optimizer(nullptr,std::move(settings)),f_(fixture),threshold_(threshold) {}
    std::vector<Batch> default_batches() const override {
        auto eval=[&](const Expr &e){return f_.compiler.evaluate_for_folding(e);};
        c::EliminateLimitsOptions limits{eval,[&](const std::shared_ptr<const c::Least> &e){return cspark::bind_native_least(*f_.connection,e);}};
        return {{"Limit pushdown through window",fixed_point(100),{std::make_shared<c::CollapseProject>(),std::make_shared<c::RemoveNoopOperators>(),
            std::make_shared<c::LimitPushDownThroughWindow>(threshold_),std::make_shared<c::EliminateLimits>(limits),
            std::make_shared<c::ConstantFolding>(eval),std::make_shared<c::BooleanSimplification>()}}};
    }
private: Fixture &f_;const int32_t threshold_;
};
void structure() {
    Fixture f;c::LimitPushDownThroughWindow rule(100);auto count=number(2);auto window=f.window();
    auto input=std::make_shared<c::LocalLimit>(count,window);
    auto output=std::dynamic_pointer_cast<const c::Window>(rule.apply(input));
    check(output && output->window_expressions()==window->window_expressions() && output->order_spec()==window->order_spec() && output->hint()==window->hint(),"replace outer LocalLimit, retain complete Window case-class fields");
    auto global=std::dynamic_pointer_cast<const c::GlobalLimit>(output->child());
    auto local=std::dynamic_pointer_cast<const c::LocalLimit>(global->child());
    auto sort=std::dynamic_pointer_cast<const c::Sort>(local->child());
    check(global->limit_expr()==count && local->limit_expr()==count && sort->global() && sort->order()==window->order_spec() && sort->child()==f.leaf,"original count object and global/local Limit pair above global Sort");
    check(rule.apply(output)==output,"new subtree is stable under repeated rule");
    auto root=std::make_shared<c::GlobalLimit>(count,input);
    auto changed=std::dynamic_pointer_cast<const c::GlobalLimit>(rule.apply(root));
    check(changed && changed->limit_expr()==count && std::dynamic_pointer_cast<const c::Window>(changed->child()),"outer GlobalLimit is retained by single rule");
    auto project=std::make_shared<c::Project>(c::Project::ProjectList{window->output().back()},window,c::AliasProjectionOptions{});
    auto projected=std::dynamic_pointer_cast<const c::Project>(rule.apply(std::make_shared<c::LocalLimit>(count,project)));
    check(projected && projected->project_list()==project->project_list() && std::dynamic_pointer_cast<const c::Window>(projected->child()),"Project(Window) source branch restores original projection");
    for(int32_t threshold:{-1,0,1,2}) check(c::LimitPushDownThroughWindow(threshold).apply(input)==input,"strict threshold equality and signed configuration");
    for(int32_t limit:{6,7,20}) {auto p=std::make_shared<c::LocalLimit>(number(limit),window);check(rule.apply(p)==p,"strict child.maxRows guard including equality");}
    auto unknown=f.window(c::RankingWindowKind::Rank,std::make_shared<UnknownRows>(c::LogicalPlan::Attributes{f.a}));
    check(std::dynamic_pointer_cast<const c::Window>(rule.apply(std::make_shared<c::LocalLimit>(count,unknown)))!=nullptr,"unknown maxRows preserves source forall eligibility");
    auto partitioned=f.window(c::RankingWindowKind::RowNumber,{},true);
    auto partition_limit=std::make_shared<c::LocalLimit>(count,partitioned);check(rule.apply(partition_limit)==partition_limit,"logical Window partition blocks global prefix pushdown");
    auto alias=std::dynamic_pointer_cast<const c::Alias>(partitioned->window_expressions()[0]);
    auto spec_only=std::make_shared<c::Window>(c::Window::WindowExpressions{alias},c::Expression::Children{},partitioned->order_spec(),f.leaf);
    auto spec_limit=std::make_shared<c::LocalLimit>(count,spec_only);check(rule.apply(spec_limit)==spec_limit,"individual expression partition guard is independent");
    auto noninteger=std::make_shared<c::LocalLimit>(std::make_shared<c::Literal>(d::Value::BIGINT(2)),window);check(rule.apply(noninteger)==noninteger,"IntegerLiteral extractor does not reinterpret BIGINT");
    auto ordinary=std::make_shared<c::GlobalLimit>(count,window);check(rule.apply(ordinary)==ordinary,"GlobalLimit alone is not the source LocalLimit pattern");
    auto function=std::dynamic_pointer_cast<const c::WindowExpression>(std::dynamic_pointer_cast<const c::Alias>(window->window_expressions()[0])->child())->window_function();
    auto other=std::make_shared<OtherRowNumberLike>(std::dynamic_pointer_cast<const c::RankingWindowFunction>(function)->definition());
    auto spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),std::dynamic_pointer_cast<const c::WindowFunction>(other)->frame());
    auto negative=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(other,spec),"other")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto negative_limit=std::make_shared<c::LocalLimit>(count,negative);check(rule.apply(negative_limit)==negative_limit,"a RowNumberLike subtype is not an approved concrete function");
    auto descriptor=std::dynamic_pointer_cast<const c::WindowExpression>(std::dynamic_pointer_cast<const c::Alias>(window->window_expressions()[0])->child());
    auto wrong_frame=std::make_shared<c::SpecifiedWindowFrame>(c::RangeFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
    auto wrong_spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),wrong_frame);
    auto malformed=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(descriptor->window_function(),wrong_spec),"wrong_frame")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto wrong_limit=std::make_shared<c::LocalLimit>(count,malformed);check(rule.apply(wrong_limit)==wrong_limit,"exact ROWS boundary/frame eligibility");
    auto bare=std::make_shared<c::Window>(c::Window::WindowExpressions{f.a},c::Expression::Children{},window->order_spec(),f.leaf);
    auto bare_limit=std::make_shared<c::LocalLimit>(count,bare);check(rule.apply(bare_limit)==bare_limit,"Alias(WindowExpression) is required");
    auto cast_count=f.compiler.bind_cast(std::make_shared<c::Cast>(count,d::LogicalType::INTEGER));
    auto foldable=std::make_shared<c::LocalLimit>(cast_count,window);check(rule.apply(foldable)==foldable,"single rule does not evaluate a foldable non-Literal limit");
    auto second=f.window(c::RankingWindowKind::DenseRank);auto multiple=window->window_expressions();
    multiple.insert(multiple.end(),second->window_expressions().begin(),second->window_expressions().end());
    auto combined=std::make_shared<c::Window>(multiple,c::Expression::Children{},window->order_spec(),f.leaf);
    check(std::dynamic_pointer_cast<const c::Window>(rule.apply(std::make_shared<c::LocalLimit>(count,combined)))!=nullptr,"multiple approved functions are all qualified");
    auto count_function=cspark::bind_native_count(*f.connection,f.a)->to_aggregate_expression();
    auto aggregate_window=std::make_shared<c::Window>(c::Window::WindowExpressions{std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(count_function,spec),"count")},c::Expression::Children{},window->order_spec(),f.leaf);
    auto aggregate_limit=std::make_shared<c::LocalLimit>(count,aggregate_window);check(rule.apply(aggregate_limit)==aggregate_limit,"real native Count does not acquire ranking eligibility");
    multiple.push_back(aggregate_window->window_expressions()[0]);
    auto mixed=std::make_shared<c::Window>(multiple,c::Expression::Children{},window->order_spec(),f.leaf);
    auto mixed_limit=std::make_shared<c::LocalLimit>(count,mixed);check(rule.apply(mixed_limit)==mixed_limit,"one unsupported function blocks the whole Window");

}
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
void combinations() {
    Fixture f;c::LimitPushDownThroughWindow rule(100);
    for(auto kind:{c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) for(bool descending:{false,true}) for(int n:{0,1,2,4}) {
        auto window=f.window(kind,{},false,descending);auto input=c::Limit::apply(number(n),window);
        check(execute(f,input)==execute(f,rule.apply(input)),"complete native Window/Sort/Limit composition preserves NULL/duplicate ranking rows");
    }
    auto one=f.window(),two=f.window(c::RankingWindowKind::DenseRank);auto expressions=one->window_expressions();
    expressions.insert(expressions.end(),two->window_expressions().begin(),two->window_expressions().end());
    auto multi=std::make_shared<c::Window>(expressions,c::Expression::Children{},one->order_spec(),f.leaf);
    auto multi_limit=c::Limit::apply(number(2),multi);check(execute(f,multi_limit)==execute(f,rule.apply(multi_limit)),"native multi-function window keeps both output identities and values");
    auto window=f.window(c::RankingWindowKind::Rank);auto project=std::make_shared<c::Project>(c::Project::ProjectList{window->output().back()},window);
    auto projected=c::Limit::apply(number(2),project);check(execute(f,projected)==execute(f,rule.apply(projected)),"native Project branch retains projected values");
    auto nested=f.window(c::RankingWindowKind::DenseRank,f.window(c::RankingWindowKind::RowNumber),false,true);
    auto nested_limit=c::Limit::apply(number(2),nested);check(execute(f,nested_limit)==execute(f,rule.apply(nested_limit)),"different-order nested windows retain lower window full input");
    c::OptimizerSettings testing;testing.rule_executor.testing=true;
    auto source=c::Limit::apply(number(2),f.window());auto optimized=SourceBatch(f,100,testing).execute(source);
    check(execute(f,source)==execute(f,optimized),"original six-rule fixed point with testing integrity checks");
    int32_t threshold=100;SourceBatch captured(f,threshold,testing);threshold=1;
    auto configured=c::Limit::apply(number(2),f.window());
    check(captured.execute(configured)->exists([](const LP &p){return dynamic_cast<const c::Sort *>(p.get())!=nullptr;}),"query threshold is captured rather than read from later mutable state");
    auto disabled_by_threshold=c::Limit::apply(number(2),f.window());
    check(!SourceBatch(f,threshold,testing).execute(disabled_by_threshold)->exists([](const LP &p){return dynamic_cast<const c::Sort *>(p.get())!=nullptr;}),"different query threshold is consumed by the original rule sequence");
    {
        auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.LimitPushDownThroughWindow");
        cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto without=c::Limit::apply(number(2),f.window());check(SourceBatch(f,100,testing).execute(without)->fast_equals(*without),"optional rule exclusion preserves legal unoptimized plan");
        });
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{structure();combinations();return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
