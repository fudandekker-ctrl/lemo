#include "lemo/native_planning/metrics.hpp"
#include "lemo/protocol/metrics_programs.hpp"
#include "lemo/common/task_metrics_state.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <algorithm>
#include <filesystem>
#include <map>
#include <set>
namespace lemo {
namespace d = duckdb;
namespace {
using Row = NativeMetricsAggregation::Row;
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
d::unique_ptr<d::Expression> positional(d::unique_ptr<d::Expression> expression,
        const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(expression, [&](auto &ref, auto &node) {
        auto found = std::find(bindings.begin(), bindings.end(), ref.Binding());
        require(found != bindings.end(), "metric definition references a foreign input");
        node = d::make_uniq<d::BoundReferenceExpression>(ref.GetReturnType(), d::idx_t(found - bindings.begin()));
    });
    return expression;
}
Row own_batch(const d::DataChunk &input) {
    auto result = std::make_shared<d::DataChunk>(); result->Initialize(d::Allocator::DefaultAllocator(), input.GetTypes());
    input.Copy(*result, 0); return result;
}
class AggregateState {
public:
    AggregateState(d::shared_ptr<d::DatabaseInstance> database, const NativeTaskFragment &fragment)
        : database_(std::move(database)), connection_(*database_) {
        auto plan = restore_native_task_plan(connection_, fragment);
        require(plan.root->type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY, "metric program is not an aggregate root");
        auto &aggregate = plan.root->Cast<d::LogicalAggregate>();
        require(aggregate.groups.empty() && aggregate.children.size() == 1, "metric program must aggregate the whole partition");
        aggregate.children[0]->ResolveOperatorTypes(); input_types_ = aggregate.children[0]->types;
        const auto bindings = aggregate.children[0]->GetColumnBindings();
        for (auto &expression : aggregate.expressions) {
            require(expression->GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE && !expression->Cast<d::BoundAggregateExpression>().IsDistinct(),
                "metric kernel requires native non-DISTINCT aggregates");
            expressions_.push_back(positional(std::move(expression), bindings));
        }
        global_ = std::make_unique<d::GlobalUngroupedAggregateState>(d::Allocator::Get(*connection_.context), expressions_);
        local_ = std::make_unique<d::LocalUngroupedAggregateState>(*global_);
        execute_ = std::make_unique<d::UngroupedAggregateExecuteState>(*connection_.context, expressions_, input_types_);
    }
    void add(const d::DataChunk &batch) {
        require(batch.GetTypes() == input_types_, "metric batch types differ from the frozen program");
        execute_->Reset(); execute_->Sink(*local_, const_cast<d::DataChunk &>(batch));
    }
    Row snapshot() {
        global_->Combine(*local_); local_ = std::make_unique<d::LocalUngroupedAggregateState>(*global_);
        d::vector<d::LogicalType> types; for (const auto &expression : expressions_) types.push_back(expression->GetReturnType());
        d::DataChunk result; result.Initialize(d::Allocator::DefaultAllocator(), types); global_->Finalize(result);
        return own_batch(result);
    }
private:
    // Destroy state before its owning expressions, connection and database.
    d::shared_ptr<d::DatabaseInstance> database_;
    d::Connection connection_;
    d::vector<d::unique_ptr<d::Expression>> expressions_;
    d::vector<d::LogicalType> input_types_;
    std::unique_ptr<d::GlobalUngroupedAggregateState> global_;
    std::unique_ptr<d::LocalUngroupedAggregateState> local_;
    std::unique_ptr<d::UngroupedAggregateExecuteState> execute_;
};
}
namespace {
std::string marker_alias(const TaskMetricsBinding &binding) {
    return "__lemo_collect_metrics_" + std::to_string(binding.accumulator) + "_" + binding.definition.identity;
}
}
LogicalMetricsFilter::LogicalMetricsFilter(TaskMetricsBinding binding, d::unique_ptr<d::LogicalOperator> child)
    : d::LogicalFilter(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true))), binding_(std::move(binding)) {
    expressions[0]->SetAlias(d::Identifier(marker_alias(binding_)));
    children.push_back(std::move(child)); ResolveOperatorTypes();
}
std::vector<NativeMetricsMarker> native_metrics_markers(d::LogicalOperator &root) {
    std::vector<NativeMetricsMarker> result; std::vector<uint32_t> path;
    const auto visit = [&](const auto &self, d::LogicalOperator &node) -> void {
        if (auto marker = dynamic_cast<LogicalMetricsFilter *>(&node)) result.push_back({marker->metrics_binding(), path});
        for (size_t i = 0; i < node.children.size(); ++i) { path.push_back(uint32_t(i)); self(self, *node.children[i]); path.pop_back(); }
    };
    visit(visit, root); return result;
}
void validate_native_metrics_markers(d::LogicalOperator &root, const std::vector<NativeMetricsMarker> &markers) {
    // Check against the frozen graph before Region source substitution changes
    // child paths. Aliases alone cannot certify a different location.
    for (const auto &marker : markers) {
        auto *node = &root;
        for (auto child : marker.path) {
            require(child < node->children.size(), "native metrics marker path is outside its frozen graph");
            node = node->children[child].get();
        }
        require(node->type == d::LogicalOperatorType::LOGICAL_FILTER && node->children.size() == 1 &&
            node->expressions.size() == 1 && node->Cast<d::LogicalFilter>().projection_map.empty(),
            "native metrics marker is not a frozen pass-through filter");
        const auto &condition = *node->expressions[0];
        require(condition.GetAlias().GetIdentifierName() == marker_alias(marker.binding) &&
            condition.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
            condition.Cast<d::BoundConstantExpression>().GetValue() == d::Value::BOOLEAN(true),
            "native metrics marker differs from its frozen binding");
    }
}
struct NativeMetricsState::Impl {
    std::string definition;
    Row closed;
    std::unique_ptr<AggregateState> updating;
};
NativeMetricsState::NativeMetricsState(std::shared_ptr<Impl> value) : impl_(std::move(value)) {}
struct NativeMetricsAggregation::Impl {
    Impl(MetricsAggregationDefinition &&definition, d::shared_ptr<d::DatabaseInstance> db)
        : programs(decode_metrics_aggregation_programs(definition)), identity(std::move(definition.identity)),
          input_columns(definition.input_columns), database(std::move(db)) {
        require(bool(database), "missing actual metrics database");
    }
    const MetricsAggregationPrograms programs;
    const std::string identity;
    const uint32_t input_columns;
    d::shared_ptr<d::DatabaseInstance> database;
    Row empty() const { AggregateState state(database, programs.update); return state.snapshot(); }
    Row combine(Row a, Row b) const {
        if (!a) return b; if (!b) return a;
        AggregateState state(database, programs.merge); state.add(*a); state.add(*b); return state.snapshot();
    }
    Row snapshot(NativeMetricsState::Impl &buffer) const {
        return combine(buffer.closed, buffer.updating ? buffer.updating->snapshot() : Row{});
    }
};
NativeMetricsAggregation::NativeMetricsAggregation(MetricsAggregationDefinition definition, d::shared_ptr<d::DatabaseInstance> database)
    : impl_(std::make_unique<Impl>(std::move(definition), std::move(database))) {}
NativeMetricsAggregation::~NativeMetricsAggregation() = default;
const std::string &NativeMetricsAggregation::identity() const { return impl_->identity; }
NativeMetricsAggregation::Buffer NativeMetricsAggregation::create_buffer() const {
    auto value = std::make_shared<NativeMetricsState::Impl>(); value->definition = identity();
    return Buffer(new NativeMetricsState(std::move(value)));
}
NativeMetricsAggregation::Buffer NativeMetricsAggregation::copy_buffer(const Buffer &source) const {
    require(source && source->impl_->definition == identity(), "foreign native metrics buffer");
    auto result = create_buffer(); result->impl_->closed = impl_->snapshot(*source->impl_); return result;
}
void NativeMetricsAggregation::update(Buffer &target, const d::DataChunk &batch) const {
    require(target && target->impl_->definition == identity(), "foreign native metrics buffer");
    auto &buffer = *target->impl_;
    if (!buffer.updating) buffer.updating = std::make_unique<AggregateState>(impl_->database, impl_->programs.update);
    if (!impl_->input_columns) {
        d::DataChunk carrier; carrier.InitializeEmpty({d::LogicalType::BOOLEAN});
        carrier.data[0].Reference(d::Value::BOOLEAN(true), d::count_t(batch.size()));
        carrier.SetCardinalityUnsafe(batch.size());
        buffer.updating->add(carrier);
    } else buffer.updating->add(batch);
}
void NativeMetricsAggregation::merge(Buffer &target, const Buffer &source) const {
    require(target && source && target->impl_->definition == identity() && source->impl_->definition == identity(), "foreign native metrics buffers");
    auto combined = impl_->combine(impl_->snapshot(*target->impl_), impl_->snapshot(*source->impl_));
    target->impl_->closed = std::move(combined); target->impl_->updating.reset();
}
NativeMetricsAggregation::Row NativeMetricsAggregation::value(const Buffer &source) const {
    Row state = source ? export_state(source) : impl_->empty();
    d::Connection connection(*impl_->database);
    auto plan = restore_native_task_plan(connection, impl_->programs.result);
    require(plan.root->type == d::LogicalOperatorType::LOGICAL_PROJECTION && plan.root->children.size() == 1,
            "metric result program is not a native projection");
    auto &projection = plan.root->Cast<d::LogicalProjection>(); const auto bindings = projection.children[0]->GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions; d::vector<d::LogicalType> types;
    for (auto &expression : projection.expressions) { types.push_back(expression->GetReturnType()); expressions.push_back(positional(std::move(expression), bindings)); }
    d::DataChunk result; result.Initialize(d::Allocator::DefaultAllocator(), types);
    d::ExpressionExecutor executor(*connection.context, expressions);
    executor.Execute(const_cast<d::DataChunk &>(*state), result); return own_batch(result);
}
NativeMetricsAggregation::Row NativeMetricsAggregation::export_state(const Buffer &source) const {
    require(source && source->impl_->definition == identity(), "foreign native metrics buffer"); return impl_->snapshot(*source->impl_);
}
NativeMetricsAggregation::Buffer NativeMetricsAggregation::import_state(const d::DataChunk &batch) const {
    require(batch.size() == 1, "a metric state receipt must contain one native row");
    AggregateState state(impl_->database, impl_->programs.merge); state.add(batch);
    auto result = create_buffer(); result->impl_->closed = state.snapshot(); return result;
}
NativeMetricsAggregation::Row NativeMetricsAggregation::read_state_file(const std::string &path) const {
    // File permissions are database-wide. Never grant the shared planning
    // instance access to a Task's private, verified metric receipt.
    const auto file = std::filesystem::absolute(path).lexically_normal();
    require(std::filesystem::is_regular_file(std::filesystem::symlink_status(file)),
        "metric state must be a local regular file");
    d::DBConfig config;
    config.SetOptionByName("enable_external_access", d::Value::BOOLEAN(false));
    config.SetOptionByName("autoload_known_extensions", d::Value::BOOLEAN(false));
    config.SetOptionByName("autoinstall_known_extensions", d::Value::BOOLEAN(false));
    config.SetOptionByName("enable_external_file_cache", d::Value::BOOLEAN(false));
    config.SetOptionByName("threads", d::Value::BIGINT(1));
    d::DuckDB reader(nullptr, &config);
    auto &settings = d::DBConfig::GetConfig(*reader.instance);
    settings.AddAllowedPath(file.string());
    d::Connection connection(reader);
    const auto &fragment = impl_->programs.merge;
    NativeFileInput input; input.port = fragment.sources.at(0).port; input.locations = {file.string()};
    auto root = restore_native_task(connection, fragment, {input});
    // Restoration installs the frozen session dialect. Lock only after
    // that installation, keeping the file restriction active throughout.
    settings.SetOptionByName("lock_configuration", d::Value::BOOLEAN(true));
    require(root->type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && root->children.size() == 1,
        "metric state reader lost its native source");
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root->children[0])));
    result->Complete(); if (result->HasError()) result->ThrowError();
    require(result->RowCount() == 1, "metric state file must contain exactly one native row");
    auto batch = result->Fetch(); require(batch && batch->size() == 1, "metric state file has no complete native batch");
    return own_batch(*batch);
}
} // namespace lemo

// This adapter is installed only after native Region copying/source rebinding,
// before DuckDB optimization. It is never serialized as a physical operator.
#include "lemo/rdd/task_context.hpp"
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/execution/operator/projection/physical_projection.hpp>
#include <duckdb/execution/execution_context.hpp>
namespace lemo {
namespace {
struct MetricsOperatorState final : d::GlobalOperatorState {
    MetricsOperatorState(const MetricsAggregationDefinition &definition, d::ClientContext &context)
        : engine(definition, context.db) {}
    NativeMetricsAggregation engine;
    NativeMetricsAggregation::Buffer buffer;
    bool submitted = false;
};
class PhysicalMetricsTap final : public d::PhysicalOperator {
public:
    PhysicalMetricsTap(d::PhysicalPlan &plan, d::vector<d::LogicalType> types, TaskMetricsBinding binding,
            std::weak_ptr<TaskContext> task, size_t input_columns)
        : d::PhysicalOperator(plan, d::PhysicalOperatorType::EXTENSION, std::move(types), 0),
          binding_(std::move(binding)), task_(std::move(task)), input_columns_(input_columns) {}
    d::unique_ptr<d::GlobalOperatorState> GetGlobalOperatorState(d::ClientContext &context) const override {
        return d::make_uniq<MetricsOperatorState>(binding_.definition, context);
    }
    bool RequiresOperatorFinalize() const override { return true; }
    d::OperatorResultType Execute(d::ExecutionContext &, d::DataChunk &input, d::DataChunk &output,
            d::GlobalOperatorState &global, d::OperatorState &) const override {
        auto &state = global.Cast<MetricsOperatorState>();
        if (input.size()) {
            if (!state.buffer) state.buffer = state.engine.create_buffer();
            require(input_columns_ <= input.ColumnCount(), "native metrics lost their original input columns");
            auto types = input.GetTypes(); types.resize(input_columns_);
            d::DataChunk metrics; metrics.InitializeEmpty(types);
            for (size_t i = 0; i < input_columns_; ++i) metrics.data[i].Reference(input.data[i]);
            metrics.SetCardinalityUnsafe(input.size()); state.engine.update(state.buffer, metrics);
        }
        output.Reference(input); return d::OperatorResultType::NEED_MORE_INPUT;
    }
    d::OperatorFinalResultType OperatorFinalize(d::Pipeline &, d::Event &, d::ClientContext &,
            d::OperatorFinalizeInput &input) const override {
        auto &state = input.global_state.Cast<MetricsOperatorState>();
        if (!state.submitted) {
            const auto task = task_.lock(); require(bool(task), "native metrics TaskContext has expired");
            std::shared_ptr<const NativeMetricsStateData> snapshot;
            if (state.buffer) snapshot = NativeMetricsStateData::copy(*state.engine.export_state(state.buffer));
            task->record_native_metric({binding_.accumulator, binding_.definition.identity, std::move(snapshot)});
            state.submitted = true;
        }
        return d::OperatorFinalResultType::FINISHED;
    }
private:
    TaskMetricsBinding binding_;
    std::weak_ptr<TaskContext> task_;
    size_t input_columns_;
};
class LogicalMetricsTap final : public d::LogicalExtensionOperator {
public:
    LogicalMetricsTap(TaskMetricsBinding binding, d::unique_ptr<d::LogicalOperator> child, std::weak_ptr<TaskContext> task)
        : binding_(std::move(binding)), task_(std::move(task)) {
        child->ResolveOperatorTypes(); columns_ = child->GetColumnBindings(); types = child->types;
        for (size_t i = 0; i < columns_.size(); ++i)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i], columns_[i]));
        children.push_back(std::move(child));
        input_columns_ = binding_.definition.input_columns;
    }
    d::string GetExtensionName() const override { return "lemo_collect_metrics"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override { return columns_; }
    d::PhysicalOperator &CreatePlan(d::ClientContext &, d::PhysicalPlanGenerator &planner) override {
        auto *child = &planner.CreatePlan(*children[0]);
        bool identity = expressions.size() == child->GetTypes().size();
        for (size_t i = 0; i < expressions.size(); ++i)
            identity = identity && expressions[i]->GetExpressionType() == d::ExpressionType::BOUND_REF &&
                expressions[i]->Cast<d::BoundReferenceExpression>().Index() == i;
        if (!identity) {
            auto &projection = planner.Make<d::PhysicalProjection>(types, std::move(expressions), estimated_cardinality);
            projection.children.push_back(*child); child = &projection;
        }
        auto &tap = planner.Make<PhysicalMetricsTap>(types, binding_, task_, input_columns_);
        tap.children.push_back(*child); return tap;
    }
protected:
    void ResolveTypes() override {
        types.clear(); for (const auto &expression : expressions) types.push_back(expression->GetReturnType());
    }
private:
    TaskMetricsBinding binding_;
    std::weak_ptr<TaskContext> task_;
    d::vector<d::ColumnBinding> columns_;
    size_t input_columns_;
};
}
void install_native_metrics(d::Connection &, d::unique_ptr<d::LogicalOperator> &root,
        const std::vector<TaskMetricsBinding> &metrics) {
    std::map<std::string, TaskMetricsBinding> bindings;
    for (const auto &binding : metrics) {
        const auto [found, inserted] = bindings.emplace(marker_alias(binding), binding);
        require(inserted || found->second == binding, "conflicting native metric marker binding");
    }
    if (bindings.empty()) return;
    auto *active = TaskContext::get(); require(active, "CollectMetrics requires its actual TaskContext");
    std::weak_ptr<TaskContext> task = active->shared_from_this();
    std::set<std::string> installed;
    const auto rewrite = [&](const auto &self, d::unique_ptr<d::LogicalOperator> &node) -> void {
        for (auto &child : node->children) self(self, child);
        if (node->type != d::LogicalOperatorType::LOGICAL_FILTER || node->expressions.size() != 1 || node->children.size() != 1) return;
        auto found = bindings.find(node->expressions[0]->GetAlias().GetIdentifierName());
        if (found == bindings.end()) return;
        const auto &condition = *node->expressions[0];
        require(condition.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
                condition.Cast<d::BoundConstantExpression>().GetValue() == d::Value::BOOLEAN(true) &&
                node->Cast<d::LogicalFilter>().projection_map.empty(), "native metrics marker changed its TRUE pass-through contract");
        installed.insert(found->first);
        node = d::make_uniq<LogicalMetricsTap>(found->second, std::move(node->children[0]), task);
    };
    rewrite(rewrite, root);
    require(installed.size() == bindings.size(), "native metrics marker is absent from its actual Task graph");
}
} // namespace lemo
