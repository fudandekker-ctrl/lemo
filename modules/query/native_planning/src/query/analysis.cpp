#include <duckdb/main/database.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <mutex>
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/types.hpp"
#include "query_internal.hpp"
#include "../shared/native_query_expression.hpp"
#include "lemo/native_planning/query.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <map>
#include <set>
#include <stdexcept>

namespace lemo {
namespace {
namespace d=duckdb;
void require(bool value,const std::string &message) {if(!value)throw std::invalid_argument(message);}
struct Observations : d::ClientContextState {
    std::map<uint32_t,d::LogicalType> types;
};
d::unique_ptr<d::FunctionData> observe(d::BindScalarFunctionInput &input) {
    auto &arguments=input.GetArguments();
    require(arguments.size()==2 && arguments[0]->GetReturnType()==d::LogicalType::BIGINT,"native analysis observer identity type");
    // Binding the BIGINT signature can wrap a generated small integer literal
    // in a native cast. Inspect that constant without evaluating an expression.
    const d::Expression *identity_expression=arguments[0].get();
    while(d::BoundCastExpression::IsCast(*identity_expression)) {
        const auto &cast=identity_expression->Cast<d::BoundFunctionExpression>();
        require(d::BoundCastExpression::HasValidBindData(cast) && !d::BoundCastExpression::IsTryCast(cast),"native analysis observer identity cast");
        identity_expression=&d::BoundCastExpression::Child(cast);
    }
    require(identity_expression->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT,"native analysis observer requires constant identity");
    const auto &identity=identity_expression->Cast<d::BoundConstantExpression>().GetValue();
    require(!identity.IsNull() && identity.type().IsIntegral(),"native analysis observer identity constant type");
    const auto id=identity.GetValue<int64_t>();require(id>0 && uint64_t(id)<=UINT32_MAX,"native analysis observer identity range");
    auto collector_state=input.GetClientContext().registered_state->Get<Observations>("lemo_native_analysis_observations_v1");
    require(bool(collector_state),"native analysis observer outside analysis request");
    auto &function=input.GetBoundFunction();auto &collector=*collector_state;
    const auto &type=arguments[1]->GetReturnType();
    const auto inserted=collector.types.emplace(static_cast<uint32_t>(id),type);
    require(inserted.second || inserted.first->second.EqualsIncludingCollation(type),"native analysis conflicting observed type id="+std::to_string(id));
    function.SetReturnType(type);return nullptr;
}
d::unique_ptr<d::Expression> unwrap(d::FunctionBindExpressionInput &input) {
    require(input.children.size()==2,"native analysis observer children");return std::move(input.children[1]);
}
NativeInferredType inferred(uint32_t id,const d::LogicalType &type) {
    NativeInferredType result{id,type.ToString(),{}};
    try {result.public_type=encode_duckdb_type(type);}
    catch(const UnsupportedTypeEncoding &) {}
    return result;
}
std::set<uint32_t> requested_ids(const NativeAnalysisRequest &request) {
    const auto &query = request.query;
    std::set<uint32_t> ids;
    const auto projection_ids = [&](const auto &self, const AnalysisExpression &e) -> void {
        if (e.kind == ExpressionKind::Scalar && e.name == "__lemo_native_analysis_expression")
            ids.insert(static_cast<uint32_t>(e.integer));
        for (const auto &child : e.children) self(self, child);
    };
    for (const auto &p : request.projections) projection_ids(projection_ids, p.expression);
    std::function<void(const Expression &)> visit=[&](const Expression &value) {
        if(!value)return;
        if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_analysis_expression")ids.insert(static_cast<uint32_t>(value->integer));
        for(const auto &child:value->children)visit(child);
    };
    std::function<void(const CalendarOffset &)> calendar=[&](const auto &offset) {
        if(offset.factor)visit(*offset.factor);for(const auto &child:offset.arguments)calendar(child);
    };
    for(const auto &block:query.native_blocks) {
        for(const auto &input:block.inputs)for(const auto &row:input.rows)for(const auto &value:row)visit(value);
        for(const auto &join:block.joins)visit(join.condition);
        for(const auto &projection:block.projections)visit(projection.expression);
        visit(block.filter);visit(block.having);visit(block.limit_expression);visit(block.offset_expression);for(const auto &group:block.groups)visit(group);
        for(const auto &order:block.order)visit(order.expression);
        for(const auto &key:block.distinct_on)visit(key);
        for(const auto &subquery:block.subqueries)visit(subquery.test);
        for(const auto &aggregate:block.aggregates) {for(const auto &arg:aggregate.arguments)visit(arg);visit(aggregate.filter);}
        for(const auto &window:block.windows) {
            for(const auto &arg:window.arguments)visit(arg);for(const auto &key:window.partitions)visit(key);
            for(const auto &order:window.order)visit(order.expression);visit(window.filter);
            visit(window.start_expression);visit(window.end_expression);
            if(window.start_calendar)calendar(*window.start_calendar);if(window.end_calendar)calendar(*window.end_calendar);
        }
    }
    return ids;
}
void no_observer(d::unique_ptr<d::Expression> &expression) {
    d::ExpressionIterator::EnumerateExpression(expression, [](d::Expression &value) {
        if (value.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION)
            require(value.Cast<d::BoundFunctionExpression>().Function().GetName() != "__lemo_observe_type",
                    "native analysis observer survived binding");
    });
}
void no_observer(d::LogicalOperator &root) {
    d::LogicalOperatorVisitor::EnumerateExpressions(root, [](d::unique_ptr<d::Expression> *expression) {
        no_observer(*expression);
    });
    for(auto &child:root.children)no_observer(*child);
}
}
NativeAnalysisResult analyze_native_query(const NativeAnalysisRequest &request,const TableCatalog &fixed,
        const std::shared_ptr<NativePlanningRuntime> &runtime) {
    StartupTrace timing("master","analysis.total");
    validate_native_analysis(request);
    const auto expected=requested_ids(request);
    auto private_database=runtime ? nullptr : std::make_unique<d::DuckDB>(nullptr);
    d::Connection connection(runtime ? runtime->database() : *private_database);
    configure_native_query_dialect(connection, request.query);
    if(private_database) {
        if(!builtin_identities_ready())initialize_builtin_identities(connection);
        native_query_detail::register_public_sum_result(connection);
    }
    auto observations=connection.context->registered_state->GetOrCreate<Observations>("lemo_native_analysis_observations_v1");
    static std::mutex registration_mutex;
    {
        std::lock_guard<std::mutex> guard(registration_mutex);
        connection.context->RunFunctionInTransaction([&] {
            d::ScalarFunction function(d::Identifier("__lemo_observe_type"),{d::LogicalType::BIGINT,d::LogicalType::ANY},
                d::LogicalType::ANY,nullptr,observe);
            function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
            function.SetBindExpressionCallback(unwrap);
            d::CreateScalarFunctionInfo info(std::move(function));
            info.on_conflict=d::OnCreateConflict::IGNORE_ON_CONFLICT;
            d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
            auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                d::QualifiedName("system","main","__lemo_observe_type"));
            auto actual=entry.functions.GetFunctionByArguments(*connection.context,{d::LogicalType::BIGINT,d::LogicalType::ANY});
            require(actual->GetBindCallback()==observe && actual->GetBindExpressionCallback()==unwrap,
                "native analysis observer registration conflict");
        });
    }
    { StartupTrace phase("master","analysis.bind_sources"); (void)native_query_detail::bind_sources(connection,request.query,fixed); }
    NativeAnalysisResult result;
    auto roots = request.projections.empty()
        ? native_query_detail::bind_analysis_projection(connection, request.query)
        : std::make_optional(native_query_detail::bind_analysis_projection(connection, request));
    if (roots) {
        const auto &fields = request.query.native_blocks.front().output_schema;
        require(roots->size() == (request.projections.empty() ? fields.size() : request.projections.size()),
                "native local analysis output signature");
        for (size_t i = 0; i < roots->size(); ++i) {
            no_observer((*roots)[i]);
            const auto &name = request.projections.empty() ? fields[i].name : request.projections[i].name;
            result.fields.push_back({name, inferred(0, (*roots)[i]->GetReturnType())});
        }
    } else {
        auto statement=d::make_uniq<d::SelectStatement>();statement->node=[&] { StartupTrace phase("master","analysis.build_ast");
            return native_query_detail::build_query(connection,request.query); }();
        connection.context->RunFunctionInTransaction([&] {
            // The public owning overload calls OptimizeStatement, which in pinned
            // DuckDB 2.0.0 only rewrites ASTs when remote catalogs are attached.
            // This isolated database has none. Do not call logical Planner::Optimize.
            d::Planner planner(*connection.context);
            { StartupTrace phase("master","analysis.binder"); planner.CreatePlan(std::move(statement)); }
            require(planner.plan && planner.properties.bound_all_parameters,"native analysis unresolved statement");
            no_observer(*planner.plan);
            require(planner.names.size()==planner.types.size(),"native analysis output signature");
            if(request.query.native_blocks.at(request.query.native_root-1).output_schema.empty()) {
                require(planner.names.size()==1 && planner.names[0].GetIdentifierName()==native_query_detail::zero_width_analysis_column &&
                    planner.types[0]==d::LogicalType::INTEGER,"native zero-column analysis token changed");
                return; // Type preparation only; no synthetic field enters the PG/LP contract.
            }
            for(size_t i=0;i<planner.types.size();++i)result.fields.push_back({planner.names[i].GetIdentifierName(),inferred(0,planner.types[i])});
        });
    }
    for(auto id:expected)require(observations->types.count(id),"native analysis missing observed type id="+std::to_string(id));
    require(observations->types.size()==expected.size(),"native analysis unexpected observed identity");
    for(const auto &item:observations->types)result.expressions.push_back(inferred(item.first,item.second));
    validate_native_analysis_result(result);return result;
}
}
