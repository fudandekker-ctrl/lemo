#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "../planning_fixture.hpp"
#include "cspark/catalyst/analysis/resolve_window_frame.hpp"
#include "cspark/catalyst/analysis/resolve_window_order.hpp"
#include "cspark/catalyst/analysis/extract_window_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
template<class View> auto snapshot(const View &view) { return std::vector<typename View::Ptr>(view.begin(), view.end()); }
using Expr = c::Expression::Ptr;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F &&action,const char *text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("expected rejection: ")+text);
}
std::vector<std::string> rows(d::QueryResult &result) {
    if (result.HasError()) result.ThrowError(); result.Complete();
    std::vector<std::string> output;
    for (d::idx_t i=0;i<result.RowCount();++i) {
        std::string value;
        for (size_t j=0;j<result.GetTypes().size();++j) value+=result.Collection().GetValue(j,i).ToString()+"|";
        output.push_back(value);
    }
    std::sort(output.begin(),output.end()); return output;
}
struct Fixture {
    d::DuckDB database{nullptr}; d::Connection connection{database};
    c::AttributePtr a = planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    c::AttributePtr p = planning_node<c::AttributeReference>("p",d::LogicalType::INTEGER);
    c::AttributeSeq input{c::LogicalPlan::Attributes{a,p}};
    cspark::CatalystExpressionCompiler compiler{connection,input};
    c::LogicalPlan::Ptr leaf = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a,p});
    cspark::execution::PlanningBorrow<const c::RankingWindowFunction> function(c::RankingWindowKind kind) {
        cspark::execution::PlanningBorrow<const c::RankingWindowFunction> raw;
        if (kind==c::RankingWindowKind::RowNumber) raw=planning_node<c::RowNumber>();
        else if (kind==c::RankingWindowKind::Rank) raw=planning_node<c::Rank>();
        else raw=planning_node<c::DenseRank>();
        return cspark::bind_native_ranking_window(connection,raw);
    }
    cspark::execution::PlanningBorrow<const c::WindowExpression> analyzed(const cspark::execution::PlanningBorrow<const c::RankingWindowFunction> &function,
        bool partitioned,bool descending=false,bool nulls_first=true) {
        auto order=compiler.bind_order(planning_node<c::SortOrder>(a,
            descending?c::SortDirection::descending():c::SortDirection::ascending(),
            nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
        auto spec=planning_node<c::WindowSpecDefinition>(partitioned?c::Expression::Children{p}:c::Expression::Children{},
            c::SortOrder::Ordering{order},planning_node<c::UnspecifiedFrame>());
        auto expression=planning_node<c::WindowExpression>(function,spec);
        auto project=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"ranking")},leaf);
        auto result=planning_cast<const c::Project>(planning_node<c::ResolveWindowOrder>()->apply(planning_node<c::ResolveWindowFrame>()->apply(project)));
        auto alias=planning_cast<const c::Alias>(result->project_list()[0]);
        return planning_cast<const c::WindowExpression>(alias->child());
    }
};
void structure_and_analysis() {
    Fixture f;
    auto unbound=planning_node<c::RowNumber>();
    check(!unbound->resolved() && !unbound->foldable() && !unbound->nullable(),"unbound permanent RowNumber is not a callable or planner constant");
    rejects([&]{unbound->data_type();},"native binding");
    rejects([&]{unbound->make_copy({f.a});},"zero children");
    check(bool(planning_cast<const c::RowNumberLike>(unbound)),"source RowNumberLike identity");
    for (auto kind : {c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
        auto function=f.function(kind);
        check(function->resolved() && function->data_type()==d::LogicalType::BIGINT && !function->nullable() && !function->foldable(),"native BIGINT/nonnullable and source nonfoldable function metadata");
        rejects([&]{function->agg_buffer_schema();},"native window state");
        rejects([&]{function->agg_buffer_attributes();},"native window state");
        rejects([&]{function->input_agg_buffer_attributes();},"native window state");
        const c::TreeNodeTag<std::string> marker{"ranking_bind_origin"};
        function->set_tag_value(marker,std::string("kept"));
        auto rebound=cspark::bind_native_ranking_window(f.connection,function);
        check(rebound->get_tag_value(marker)==std::optional<std::string>("kept"),"binding preserves existing tree tags");
        auto wrong_kind=planning_node<c::RowNumber>(f.function(c::RankingWindowKind::DenseRank)->definition());
        check(!wrong_kind->resolved(),"native kind mismatch is not a resolved RowNumber");
        rejects([&]{wrong_kind->data_type();},"native binding");
        auto window=f.analyzed(function,true);
        check(window && window->resolved() && window->data_type()==d::LogicalType::BIGINT,"real ResolveWindowFrame/Order consume permanent ranking nodes");
        auto named=planning_node<c::Alias>(window,"rank_output");
        auto projected=planning_node<c::Project>(c::Project::ProjectList{f.a,named},f.leaf);
        auto extracted=planning_node<c::ExtractWindowExpressions>()->apply(projected);
        check(extracted->exists([](const c::LogicalPlan::Ptr &node) { return dynamic_cast<const c::Window *>(node.operator->())!=nullptr; }) &&
            extracted->output().back()->expr_id()==named->expr_id(),"real ExtractWindowExpressions consumes AggregateWindowFunction without treating it as a plain aggregate");
        auto resolved=planning_cast<const c::RankingWindowFunction>(window->window_function());
        if (kind!=c::RankingWindowKind::RowNumber) {
            check(snapshot(resolved->children())==c::Expression::Children{f.a},"RankLike internal children are exact ORDER expressions");
            check(resolved->sql()==(kind==c::RankingWindowKind::Rank?"RANK()":"DENSE_RANK()"),"internal ORDER keys are not native function arguments");
            auto copy=resolved->with_new_children({f.p});
            check(copy->children()[0]==f.p && resolved->children()[0]==f.a && copy->data_type()==d::LogicalType::BIGINT,"immutable rank children copy keeps native zero-argument definition");
            auto mismatch=planning_node<c::WindowExpression>(copy,window->window_spec());
            rejects([&]{cspark::compile_native_ranking_window_expression(f.connection,*mismatch,f.input);},"ORDER scope mismatch");
        }
        auto native=cspark::compile_native_ranking_window_expression(f.connection,*window,f.input);
        check(native->GetChildren().empty() && native->Partitions().size()==1 && native->OrderBy().size()==1 &&
            native->WindowStart()==d::WindowBoundary::UNBOUNDED_PRECEDING && native->WindowEnd()==d::WindowBoundary::CURRENT_ROW_ROWS,
            "complete native partition/order/frame with zero SQL function arguments");
        rejects([&]{f.compiler.compile(window);},"Unsupported Catalyst");
        auto wrong_frame=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},snapshot(window->window_spec()->order_spec()),
            planning_node<c::SpecifiedWindowFrame>(c::RangeFrame,planning_node<c::UnboundedPreceding>(),planning_node<c::CurrentRow>()));
        rejects([&]{cspark::compile_native_ranking_window_expression(f.connection,*planning_node<c::WindowExpression>(resolved,wrong_frame),f.input);},"analyzed ORDER");
        auto unordered=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{},planning_cast<const c::WindowFunction>(resolved)->frame());
        // RankingWindowFunction is an aggregate identity; WindowFunction is
        // a separate source-role mixin, so inspect it explicitly.
        rejects([&]{cspark::compile_native_ranking_window_expression(f.connection,*planning_node<c::WindowExpression>(resolved,unordered),f.input);},"analyzed ORDER");
    }
    rejects([&]{planning_node<c::Rank>(c::Expression::Children{nullptr});},"null ranking ORDER");
}
std::vector<std::string> execute_native(Fixture &f,const c::WindowExpression &expression,const std::string &source) {
    auto statements=f.connection.ExtractStatements(source);
    d::unique_ptr<d::LogicalOperator> child;
    f.connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*f.connection.context); planner.CreatePlan(std::move(statements[0])); child=std::move(planner.plan);
    });
    child->ResolveOperatorTypes(); const auto bindings=child->GetColumnBindings();
    d::unique_ptr<d::Expression> native=cspark::compile_native_ranking_window_expression(f.connection,expression,f.input);
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,[&](auto &reference,auto &node) {
        node=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings.at(reference.Index()));
    });
    auto window=d::make_uniq<d::LogicalWindow>(d::TableIndex(900));
    window->expressions.push_back(std::move(native)); window->children.push_back(std::move(child)); window->ResolveOperatorTypes();
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(window)));
    check(result->GetTypes().size()==3 && result->GetTypes()[2]==d::LogicalType::BIGINT,"real native window output schema");
    return rows(*result);
}
void native_rows_and_restore() {
    Fixture f;
    const std::string values="SELECT * FROM (VALUES (NULL::INTEGER,1::INTEGER),(1,1),(1,1),(3,1),(2,2)) t(a,p)";
    for (auto kind : {c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
        auto function=f.function(kind);
        for (bool partitioned : {false,true}) for (bool descending : {false,true}) for (bool nulls_first : {false,true}) {
            auto window=f.analyzed(function,partitioned,descending,nulls_first);
            auto oracle=f.connection.Query("SELECT a,p,"+function->sql()+" OVER ("+(partitioned?"PARTITION BY p ":"")+"ORDER BY a "+
                (descending?"DESC ":"ASC ")+(nulls_first?"NULLS FIRST":"NULLS LAST")+" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ("+values+") t");
            const auto expected=rows(*oracle);
            check(expected.size()==5 && execute_native(f,*window,values)==expected,"full native window preserves rank gaps/dense peers/row numbers, partition reset, NULL and sort direction");
        }
        auto empty=f.analyzed(function,false);
        check(execute_native(f,*empty,"SELECT NULL::INTEGER a,NULL::INTEGER p WHERE FALSE").empty(),"empty native input has no window output rows");
    }
    cspark::execution::PlanningBorrow<const c::RankingWindowFunction> saved;
    {
        Fixture producer; saved=producer.function(c::RankingWindowKind::DenseRank);
    }
    auto restored=f.analyzed(saved,true);
    check(execute_native(f,*restored,values).size()==5,"native definition restores in another instance after producer destruction");
    auto changed=f.connection.Query("SET dialect_compatibility_mode='spark'"); check(!changed->HasError(),"native changed dialect fixture");
    rejects([&]{cspark::compile_native_ranking_window_expression(f.connection,*restored,f.input);},"rebind");
}
void collated_partitions() {
    for (int mode : {0,1,2}) {
        d::DuckDB database(nullptr); d::Connection connection(database);
        if (mode==2) {
            auto setting=connection.Query("SET default_collation='nocase'");
            check(!setting->HasError(),"native session default collation fixture");
        }
        auto a=planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
        auto p=planning_node<c::AttributeReference>("p",mode==1?d::LogicalType::VARCHAR_COLLATION("nocase"):d::LogicalType::VARCHAR);
        c::AttributeSeq input(c::LogicalPlan::Attributes{a,p});
        cspark::CatalystExpressionCompiler compiler(connection,input);
        const std::string source=std::string("SELECT a,")+(mode==1?"p COLLATE nocase AS p":"p")+
            " FROM (VALUES (1::INTEGER,'A'::VARCHAR),(2,'a'),(3,'B'),(4,'b'),(5,NULL),(6,NULL)) t(a,p)";
        for (auto kind : {c::RankingWindowKind::RowNumber,c::RankingWindowKind::Rank,c::RankingWindowKind::DenseRank}) {
            cspark::execution::PlanningBorrow<const c::RankingWindowFunction> raw;
            if (kind==c::RankingWindowKind::RowNumber) raw=planning_node<c::RowNumber>();
            else if (kind==c::RankingWindowKind::Rank) raw=planning_node<c::Rank>(c::Expression::Children{a});
            else raw=planning_node<c::DenseRank>(c::Expression::Children{a});
            auto function=cspark::bind_native_ranking_window(connection,raw);
            auto order=compiler.bind_order(planning_node<c::SortOrder>(a,c::SortDirection::ascending()));
            auto frame=planning_cast<const c::WindowFunction>(function)->frame();
            auto spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{p},c::SortOrder::Ordering{order},frame);
            auto expression=planning_node<c::WindowExpression>(function,spec);
            auto statements=connection.ExtractStatements(source);
            d::unique_ptr<d::LogicalOperator> child;
            connection.context->RunFunctionInTransaction([&] {
                d::Planner planner(*connection.context);planner.CreatePlan(std::move(statements[0]));child=std::move(planner.plan);
            });
            child->ResolveOperatorTypes();const auto bindings=child->GetColumnBindings();
            d::unique_ptr<d::Expression> native=cspark::compile_native_ranking_window_expression(connection,*expression,input);
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,[&](auto &ref,auto &node) {
                node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));
            });
            auto window=d::make_uniq<d::LogicalWindow>(d::TableIndex(900));
            window->expressions.push_back(std::move(native));window->children.push_back(std::move(child));window->ResolveOperatorTypes();
            auto actual=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(window)));
            auto oracle=connection.Query("SELECT a,p,"+function->sql()+" OVER (PARTITION BY p ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ("+source+") t");
            const auto expected=rows(*oracle), observed=rows(*actual);
            check(expected.size()==6,"collation fixture retains all original output strings and NULL rows");
            check(observed==expected,"native window partition key must honor explicit and session-default collation");
        }
    }
}

void definition_across_frames() {
    cspark::execution::PlanningHeapHost host;
    cspark::execution::PlanningRoot<const c::RankingWindowFunction> retained;
    size_t definition_identity = 0;
    c::Origin origin; origin.line = 73; origin.object_name = u"ranking-definition";
    const c::TreeNodeTag<std::string> marker{"rooted-ranking"};
    host.invoke([&](cspark::execution::PlanningOwnerAccess &access) {
        d::DuckDB database(nullptr); d::Connection connection(database);
        auto raw = c::CurrentOrigin::with_origin(origin, [] { return planning_node<c::DenseRank>(); });
        auto function = cspark::bind_native_ranking_window(connection, raw);
        function->set_tag_value(marker, std::string("kept"));
        definition_identity = access.identity_hash(function->definition());
        retained = access.export_root(function);
    });
    host.collect();
    host.invoke([&](cspark::execution::PlanningOwnerAccess &access) {
        auto function = access.borrow(retained);
        auto cloned = planning_cast<const c::RankingWindowFunction>(function->clone());
        check(function->resolved() && function->origin().line == origin.line &&
            function->origin().object_name == origin.object_name && function->get_tag_value(marker) == "kept" &&
            access.identity_hash(function->definition()) == definition_identity &&
            cloned->definition() == function->definition(),
            "real Root traces the same managed native definition across GC and clone with Origin and tags");
        Fixture consumer;
        auto expression = consumer.analyzed(function, true);
        auto native = cspark::compile_native_ranking_window_expression(consumer.connection, *expression, consumer.input);
        check(native->GetReturnType() == d::LogicalType::BIGINT,
            "retained native ranking definition restores after its original connection and frame are destroyed");
    });
    retained.reset(); host.collect(); host.close();
}

}
int main() { try {
    cspark::execution::PlanningHeapHost host;
    host.invoke([](cspark::execution::PlanningOwnerAccess &) {
        structure_and_analysis(); native_rows_and_restore(); collated_partitions();
    });
    host.close(); definition_across_frames(); return 0; } catch(const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;} }
