#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/offset.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/common/vector/constant_vector.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <mutex>
#include <stdexcept>
namespace lemo {
namespace {
namespace d = duckdb;
constexpr const char *partition_function = "__cspark_task_partition_id_v1";
struct PartitionState : d::ClientContextState { std::optional<uint32_t> id; };
using Callback = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
void partition_id(d::DataChunk &, d::ExpressionState &state, d::Vector &result) {
    const auto value = state.GetContext().registered_state->Get<PartitionState>(partition_function);
    if (!value || !value->id) throw std::invalid_argument("native task partition context missing");
    result.SetVectorType(d::VectorType::CONSTANT_VECTOR);
    d::ConstantVector::SetNull(result, false);
    *d::ConstantVector::GetData<int64_t>(result) = *value->id;
}
}
void register_native_offset_functions(d::Connection &connection) {
    static std::mutex mutex;
    std::lock_guard<std::mutex> lock(mutex);
    connection.context->RunFunctionInTransaction([&] {
        d::ScalarFunction function(d::Identifier(partition_function), {}, d::LogicalType::BIGINT, Callback(partition_id));
        function.SetStability(d::FunctionStability::VOLATILE);
        d::CreateScalarFunctionInfo info(std::move(function));
        info.on_conflict = d::OnCreateConflict::IGNORE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context, info);
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", d::Identifier(partition_function)));
        const auto actual = entry.functions.GetFunctionByArguments(*connection.context, {});
        const auto function_callback = actual->GetFunctionCallback();
        const auto callback = function_callback.target<Callback>();
        if (!callback || *callback != partition_id || actual->HasBindCallback() || actual->HasBindExpressionCallback() ||
            actual->GetStability() != d::FunctionStability::VOLATILE || actual->GetReturnType() != d::LogicalType::BIGINT)
            throw std::invalid_argument("native task partition registration conflict");
    });
}
void set_native_task_partition(d::Connection &connection, uint32_t id) {
    connection.context->registered_state->GetOrCreate<PartitionState>(partition_function)->id = id;
}
bool native_task_partition_identity(const d::BoundFunctionExpression &call) {
    const auto &function = call.Function();
    const auto function_callback = function.GetFunctionCallback();
    const auto callback = function_callback.target<Callback>();
    return function.GetName() == d::Identifier(partition_function) && callback && *callback == partition_id &&
        !call.BindInfo() && call.GetChildren().empty() && call.GetReturnType() == d::LogicalType::BIGINT &&
        function.GetStability() == d::FunctionStability::VOLATILE && !function.HasBindCallback() && !function.HasBindExpressionCallback();
}
void bind_native_task_partition(d::LogicalOperator &root,uint32_t id) {
    const auto bind=[&](const auto &self,d::unique_ptr<d::Expression> &expression)->void {
        if(expression->GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION &&
            native_task_partition_identity(expression->Cast<d::BoundFunctionExpression>())) {
            expression=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(id));return;
        }
        d::ExpressionIterator::EnumerateChildren(*expression,[&](d::unique_ptr<d::Expression> &child){self(self,child);});
    };
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression){bind(bind,*expression);});
    for(auto &child:root.children)bind_native_task_partition(*child,id);
}
NativeLogicalPlan native_offset_plan(d::Connection &connection, const NativeOffsetContract &contract,
        const std::vector<NativeFragmentSource> &sources) {
    register_native_offset_functions(connection);
    const auto source = [&](uint32_t port) -> const NativeFragmentSource & {
        for (const auto &value : sources) if (value.port == port) return value;
        throw std::invalid_argument("native offset source missing");
    };
    const auto &data = source(contract.data_port);
    auto query = connection.TableFunction(native_source_function(data.port))->GetQueryNode();
    if(contract.role==NativeOffsetRole::Count) {
        auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(query);
        auto outer=d::make_uniq<d::SelectNode>();outer->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier("__offset_input"));
        query=std::move(outer);
    }
    auto &select = query->Cast<d::SelectNode>();
    // These are fixed metadata expressions, never reconstructed business SQL.
    auto parser=d::Parser::GetBuiltinParser();
    if (contract.role == NativeOffsetRole::Count)
        select.select_list = parser.ParseExpressionList(std::string(partition_function) + "(), count(*)");
    if (contract.role == NativeOffsetRole::Prefix) {
        if (data.names.size() != 2) throw std::invalid_argument("offset count schema width");
        const auto id = sql_identifier(data.names[0]), count = sql_identifier(data.names[1]);
        select.select_list = parser.ParseExpressionList(id + ", CAST(greatest(" + std::to_string(contract.offset) +
            "::HUGEINT - coalesce(sum(" + count + ") OVER (ORDER BY " + id +
            " ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0::HUGEINT), 0::HUGEINT) AS BIGINT)");
    }
    d::unique_ptr<d::QueryNode> metadata;
    if (contract.role == NativeOffsetRole::Apply) {
        const auto &counts = source(contract.metadata_port);
        metadata = connection.TableFunction(native_source_function(counts.port))->GetQueryNode();
        metadata->Cast<d::SelectNode>().where_clause = std::move(parser.ParseExpressionList(
            sql_identifier(counts.names.at(0)) + " = " + partition_function + "()").front());
        if (!contract.keys.empty()) {
            auto order = d::make_uniq<d::OrderModifier>();
            for (const auto &key : contract.keys) {
                auto expression = parser.ParseExpressionList(sql_identifier(data.names.at(key.column_index)));
                order->orders.emplace_back(key.descending ? d::OrderType::DESCENDING : d::OrderType::ASCENDING,
                    key.nulls_first ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST, std::move(expression.front()));
            }
            select.modifiers.push_back(std::move(order));
        }
    }
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        auto data_binder=d::Binder::CreateBinder(*connection.context,binder.get());
        auto bound = data_binder->Bind(*query);
        if (metadata) {
            auto metadata_binder=d::Binder::CreateBinder(*connection.context,binder.get());
            auto build = metadata_binder->Bind(*metadata);
            build.plan->ResolveOperatorTypes(); bound.plan->ResolveOperatorTypes();
            const auto data_bindings = bound.plan->GetColumnBindings();
            const auto data_types = bound.plan->types;
            const auto skip = build.plan->GetColumnBindings().at(1);
            auto cross = d::LogicalCrossProduct::Create(std::move(bound.plan), std::move(build.plan));
            auto limit = d::make_uniq<d::LogicalLimit>(d::BoundLimitNode{}, d::BoundLimitNode::ExpressionValue(
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, skip)));
            limit->children.push_back(std::move(cross));
            d::vector<d::unique_ptr<d::Expression>> output;
            for (size_t i = 0; i < data_bindings.size(); ++i)
                output.push_back(d::make_uniq<d::BoundColumnRefExpression>(data_types[i], data_bindings[i]));
            auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(output));
            projection->children.push_back(std::move(limit)); bound.plan = std::move(projection);
        }
        bound.plan->ResolveOperatorTypes(); result.root = std::move(bound.plan);
        result.names = std::move(bound.names); result.types = result.root->types;
    });
    return result;
}
}
