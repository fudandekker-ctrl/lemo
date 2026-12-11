#include "lemo/spark_task/metrics.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp>
#include <duckdb/execution/expression_executor.hpp>
namespace lemo {
namespace c = catalyst; namespace e = execution; namespace d = duckdb;
void require_native_metrics_full_input(e::SparkPlan::Ptr node) {
    auto access = c::CurrentAccess::get();
    if (access.cast<const e::exchange::ShuffleExchangeExec>(node) ||
        access.cast<const e::exchange::BroadcastExchangeExec>(node)) return;
    if (access.cast<const e::CollectMetricsExec>(node))
        throw std::invalid_argument("native metrics before a short-circuit consumer require demand-aware observation");
    for (auto child : node->children()) require_native_metrics_full_input(child);
}
execution::PlanningBorrow<const execution::CollectMetricsExec> native_local_limit_metrics(
        const execution::BaseLimitExec &limit) {
    if (limit.limit() <= 0 || !dynamic_cast<const execution::LocalLimitExec *>(&limit)) return {};
    const auto collector = c::CurrentAccess::get().cast<const execution::CollectMetricsExec>(limit.child());
    if (collector) require_native_metrics_full_input(collector->child());
    return collector;
}
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
d::unique_ptr<d::Expression> bind_columns(d::unique_ptr<d::Expression> expression,
        const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression, [&](auto &ref, auto &node) {
        require(ref.Index() < bindings.size(), "metric input reference is outside its actual schema");
        node = d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(), bindings[ref.Index()]);
    });
    return expression;
}
d::unique_ptr<d::Expression> positional(d::unique_ptr<d::Expression> expression,
        const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(expression, [&](auto &ref, auto &node) {
        auto found = std::find(bindings.begin(), bindings.end(), ref.Binding());
        require(found != bindings.end(), "metric definition references a foreign input");
        node = d::make_uniq<d::BoundReferenceExpression>(ref.GetReturnType(), d::idx_t(found - bindings.begin()));
    });
    return expression;
}
Schema metric_storage_schema(const d::vector<d::LogicalType> &types) {
    d::vector<d::LogicalType> storage;
    storage.reserve(types.size());
    for (const auto &type : types) storage.push_back(native_boundary_storage_type(type));
    return native_intermediate_schema(storage);
}
NativeTaskSource source_for(const e::SparkPlan::Attributes &attributes, const std::string &identity, uint32_t port,
        bool state_source = false) {
    d::vector<d::LogicalType> types; for (auto attribute : attributes) types.push_back(attribute->data_type());
    auto schema = metric_storage_schema(types);
    // Intermediate layout conservatively allows NULLs; the source attributes
    // passed to compile_native_boundary_input must carry that same contract.
    for (size_t i = 0; i < schema.size(); ++i) {
        if (state_source) schema[i].name = attributes[i]->name();
        schema[i].nullable = attributes[i]->nullable();
    }
    return {port, identity, std::move(schema)};
}
std::string freeze(d::Connection &connection, d::unique_ptr<d::LogicalOperator> root,
        const NativeTaskSource &source, const std::vector<std::string> &state_names = {}) {
    NativeLogicalPlan plan; plan.root = std::move(root); plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    auto schema = metric_storage_schema(plan.types);
    if (!state_names.empty()) {
        require(schema.size() == state_names.size(), "metric state width differs from its frozen program");
        for (size_t i = 0; i < schema.size(); ++i) schema[i].name = state_names[i];
    }
    // Metric results are positional. Their private schema cannot inherit
    // repeated display aliases from the enclosing Spark plan.
    for (const auto &field : schema) plan.names.emplace_back(field.name);
    auto fragment = serialize_native_fragment(connection, plan);
    auto checked = finalize_native_task_fragment(fragment, {source}, std::move(schema));
    return encode_native_task_fragment(checked->fragment());
}
}
MetricsAggregationDefinition compile_metrics_aggregation(d::Connection &planning_connection,
        const e::CollectMetricsExec::Metrics &metrics, const e::SparkPlan::Attributes &input) {
    // Source registrations are immutable per connection/port. A metric's
    // private input and state programs must not collide with each other or
    // with the enclosing business plan's source contracts.
    d::Connection connection(*planning_connection.context->db);
    auto access = c::CurrentAccess::get();
    auto binder = d::Binder::CreateBinder(*connection.context);
    auto physical_input = input;
    if (physical_input.empty()) physical_input.push_back(c::NodeFactory<c::AttributeReference>::make(access, "__metric_row", d::LogicalType::BOOLEAN, false));
    const auto source = source_for(physical_input, "collect-metrics-input", 1);
    auto child = compile_native_boundary_input(connection, physical_input, source, *binder);
    child->ResolveOperatorTypes(); const auto bindings = child->GetColumnBindings();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(input));
    d::vector<d::unique_ptr<d::Expression>> calls;
    e::SparkPlan::Attributes results, states;
    e::SparkPlan::Expressions rewritten;
    for (auto metric : metrics) {
        rewritten.push_back(metric->transform_down([&](const c::Expression::Ptr &node) -> c::Expression::Ptr {
            const auto aggregate = access.cast<const c::AggregateExpression>(node);
            if (!aggregate) return node;
            require(aggregate->mode() == c::AggregateMode::Complete && !aggregate->is_distinct(),
                "metric aggregation requires a non-DISTINCT complete source expression");
            auto function = access.cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
            require(bool(function), "metric aggregation requires a bound native function");
            // Provider-issued state proof, not a name/type-only capability flag.
            (void)qualify_native_aggregate_state(connection, *function);
            auto call = restore_native_aggregate_function(connection, *function, true);
            std::vector<d::unique_ptr<d::Expression>> arguments;
            for (auto expression : function->children()) arguments.push_back(compiler.compile(expression));
            d::unique_ptr<d::Expression> native = std::move(call);
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native, [&](auto &ref, auto &slot) {
                require(ref.Index() < arguments.size(), "metric aggregate argument index differs"); slot = arguments[ref.Index()]->Copy();
            });
            auto &bound = native->Cast<d::BoundAggregateExpression>();
            if (aggregate->filter()) {
                auto filter = compiler.compile(*aggregate->filter());
                auto &intrinsic = bound.GetFilterMutable();
                if (intrinsic) intrinsic = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
                    std::move(filter), std::move(intrinsic));
                else intrinsic = std::move(filter);
            }
            const auto index = calls.size();
            states.push_back(c::NodeFactory<c::AttributeReference>::make(access, "state_" + std::to_string(index), native->GetReturnType(), true));
            auto output = c::NodeFactory<c::AttributeReference>::make(access, "aggregate_" + std::to_string(index), aggregate->data_type(), aggregate->nullable());
            results.push_back(output); calls.push_back(bind_columns(std::move(native), bindings)); return output;
        }));
    }
    if (calls.empty()) {
        auto function = bind_native_count_star(connection);
        auto call = restore_native_aggregate_function(connection, *function, true);
        states.push_back(c::NodeFactory<c::AttributeReference>::make(access, "__metric_presence", call->GetReturnType(), true));
        calls.push_back(std::move(call));
    }
    auto update = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(), binder->GenerateTableIndex(), std::move(calls));
    update->children.push_back(std::move(child));
    std::vector<std::string> state_names; for (auto state : states) state_names.push_back(state->name());
    MetricsAggregationDefinition definition;
    definition.update = freeze(connection, std::move(update), source, state_names);
    const auto state_source = source_for(states, "collect-metrics-state", 2, true);
    auto merge_child = compile_native_boundary_input(connection, states, state_source, *binder);
    merge_child->ResolveOperatorTypes(); const auto state_bindings = merge_child->GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> combines;
    for (size_t i = 0; i < states.size(); ++i) {
        d::vector<d::unique_ptr<d::Expression>> argument;
        argument.push_back(d::make_uniq<d::BoundColumnRefExpression>(states[i]->data_type(), state_bindings[i]));
        auto combine = bind_native_aggregate(connection, "main", "combine_aggr", std::move(argument));
        require(combine->GetReturnType().EqualsIncludingCollation(states[i]->data_type()),
            "metric combine changed native state identity");
        combines.push_back(std::move(combine));
    }
    auto merge = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(), binder->GenerateTableIndex(), std::move(combines));
    merge->children.push_back(std::move(merge_child));
    definition.merge = freeze(connection, std::move(merge), state_source, state_names);
    auto result_child = compile_native_boundary_input(connection, states, state_source, *binder);
    result_child->ResolveOperatorTypes(); const auto result_bindings = result_child->GetColumnBindings();
    CatalystExpressionCompiler result_compiler(connection, c::AttributeSeq(results));
    d::vector<d::unique_ptr<d::Expression>> output;
    for (auto expression : rewritten) {
        auto value = result_compiler.compile(expression);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(value, [&](auto &ref, auto &slot) {
            require(ref.Index() < states.size(), "metric result reference is outside aggregate outputs");
            d::vector<d::unique_ptr<d::Expression>> argument;
            argument.push_back(d::make_uniq<d::BoundColumnRefExpression>(states[ref.Index()]->data_type(), result_bindings[ref.Index()]));
            auto finalized = bind_native_scalar(connection, "main", "finalize", std::move(argument));
            if (!finalized->GetReturnType().EqualsIncludingCollation(ref.GetReturnType()))
                throw std::invalid_argument("metric finalize changed native result type from " +
                    ref.GetReturnType().ToString() + " to " + finalized->GetReturnType().ToString());
            slot = std::move(finalized);
        });
        output.push_back(std::move(value));
    }
    auto result = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(output));
    result->children.push_back(std::move(result_child));
    definition.result = freeze(connection, std::move(result), state_source);
    definition.input_columns = uint32_t(input.size());
    definition.identity = metrics_aggregation_identity(definition);
    validate_metrics_aggregation_definition(definition); return definition;
}
namespace {
class EngineMetricsBuffer final : public e::MetricsAggregateBuffer {
public:
    explicit EngineMetricsBuffer(NativeMetricsAggregation::Buffer state) : state(std::move(state)) {}
    NativeMetricsAggregation::Buffer state;
};
class NativeMetricsKernel final : public e::MetricsAggregateKernel {
public:
    NativeMetricsKernel(MetricsAggregationDefinition definition, NativePlanningServicesAttachment services) {
        auto session = services.get()->open_compile_session();
        engine_ = std::make_shared<NativeMetricsAggregation>(std::move(definition), session->connection().context->db);
    }
    NativeMetricsKernel(MetricsAggregationDefinition definition, d::Connection &connection)
        : engine_(std::make_shared<NativeMetricsAggregation>(std::move(definition), connection.context->db)) {}
    const std::string &identity() const override { return engine_->identity(); }
    Buffer create_buffer() const override { return std::make_shared<EngineMetricsBuffer>(engine_->create_buffer()); }
    Buffer copy_buffer(const Buffer &source) const override { return std::make_shared<EngineMetricsBuffer>(engine_->copy_buffer(actual(source).state)); }
    void update(Buffer &target, const d::DataChunk &batch) const override { engine_->update(actual(target).state, batch); }
    void merge(Buffer &target, const Buffer &source) const override { engine_->merge(actual(target).state, actual(source).state); }
    Row value(const Buffer &source) const override { return engine_->value(source ? actual(source).state : NativeMetricsAggregation::Buffer{}); }
    Row export_state(const Buffer &source) const override { return engine_->export_state(actual(source).state); }
    Buffer import_state(const d::DataChunk &state) const override { return std::make_shared<EngineMetricsBuffer>(engine_->import_state(state)); }
    Row read_state_file(const std::string &path) const override { return engine_->read_state_file(path); }
private:
    EngineMetricsBuffer &actual(const Buffer &buffer) const {
        auto result = std::dynamic_pointer_cast<EngineMetricsBuffer>(buffer);
        if (!result) throw std::invalid_argument("foreign native metrics buffer");
        return *result;
    }
    std::shared_ptr<NativeMetricsAggregation> engine_;
};
} // namespace
} // namespace lemo
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<NativeMetricsKernel>> {
    static std::shared_ptr<NativeMetricsKernel> prepare(std::shared_ptr<NativeMetricsKernel> value) {
        if (!value) throw std::invalid_argument("missing actual native metrics kernel"); return value;
    }
    static void validate(const std::shared_ptr<NativeMetricsKernel> &value) { if (!value) throw std::invalid_argument("missing native metrics kernel"); }
};
}
namespace lemo {
e::MetricsAggregateKernelAttachment make_metrics_aggregate_kernel(MetricsAggregationDefinition definition,
        NativePlanningServicesAttachment services) {
    return e::MetricsAggregateKernelAttachment::from(c::qualify_native(std::make_shared<NativeMetricsKernel>(std::move(definition), std::move(services))));
}
TaskMetricsBinding bind_native_output_rows_metric(d::Connection &connection, const e::metric::SQLMetric::Ptr &metric) {
    if (!metric) throw std::invalid_argument("native output rows require their original SQLMetric");
    auto access = c::CurrentAccess::get();
    auto count = bind_native_count_star(connection)->to_aggregate_expression();
    auto named = c::NodeFactory<c::Alias>::make(access, count, "numOutputRows");
    // COUNT(*) has no business inputs. The existing native kernel supplies its
    // private boolean carrier, preserving zero-column and nested output bags.
    auto definition = compile_metrics_aggregation(connection, {named}, {});
    auto kernel = e::MetricsAggregateKernelAttachment::from(c::qualify_native(
        std::make_shared<NativeMetricsKernel>(definition, connection)));
    metric->bind_native_row_count(std::move(kernel));
    return {metric->id(), std::move(definition)};
}
} // namespace lemo
