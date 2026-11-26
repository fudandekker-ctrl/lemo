#include "task_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <duckdb/planner/operator/logical_get.hpp>
#include "lemo/native_planning/scan_preparation.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/execution/column_binding_resolver.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/optimizer/join_filter_pushdown_optimizer.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
namespace lemo {
namespace d = duckdb;
using namespace native_task_detail;
namespace native_task_detail {
// A distributed Map has already selected its Join associations. Expose its
// inputs and expressions to local optimization, but lower the selected Join
// directly through DuckDB's physical planner, just as Spark's pipeline collapse
// consumes physical Joins rather than reopening their relational Join graph.
// This adapter is connection-local and is never part of the serialized plan.
class LogicalMapJoin : public d::LogicalExtensionOperator {
public:
    LogicalMapJoin(d::unique_ptr<d::LogicalOperator> op, d::TableIndex output_index)
        : output_index_(output_index), join_(d::unique_ptr_cast<d::LogicalOperator, d::LogicalComparisonJoin>(std::move(op))) {
        types = join_->types;
        children = std::move(join_->children);
        for (auto &condition : join_->conditions) {
            if (condition.IsComparison()) {
                expressions.push_back(std::move(condition.LeftReference()));
                expressions.push_back(std::move(condition.RightReference()));
            } else expressions.push_back(std::move(condition.JoinExpressionReference()));
        }
        // The selected Join owns positional output projection maps. Declare
        // its complete child layouts as dependencies so generic column pruning
        // cannot renumber a hidden map. These references are not evaluated.
        for (const auto &child : children) {
            const auto bindings = child->GetColumnBindings();
            for (size_t index = 0; index < bindings.size(); ++index)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[index], bindings[index]));
        }
        estimated_cardinality = join_->estimated_cardinality;
        has_estimated_cardinality = join_->has_estimated_cardinality;
    }
    d::string GetExtensionName() const override { return "lemo_map_join"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override {
        return GenerateColumnBindings(output_index_, types.size());
    }
    d::vector<d::TableIndex> GetTableIndex() const override { return {output_index_}; }
    void ResolveColumnBindings(d::ColumnBindingResolver &resolver, d::vector<d::ColumnBinding> &bindings) override {
        JoinAccess access(*this);
        resolver.VisitOperator(*join_);
        bindings = GetColumnBindings();
    }
    d::PhysicalOperator &CreatePlan(d::ClientContext &, d::PhysicalPlanGenerator &planner) override {
        JoinAccess access(*this);
        join_->estimated_cardinality = estimated_cardinality;
        join_->has_estimated_cardinality = has_estimated_cardinality;
        return planner.CreatePlan(static_cast<d::LogicalOperator &>(*join_));
    }
protected:
    void ResolveTypes() override {
        JoinAccess access(*this);
        join_->ResolveOperatorTypes();
        types = join_->types;
    }
private:
    friend class MapJoinFilterView;
    // DuckDB's Join resolver handles comparison sides separately and residuals
    // against both inputs. Reuse it, including projection maps and Join types.
    // Swapping back also retains expressions rewritten by the local optimizer.
    class JoinAccess {
    public:
        explicit JoinAccess(LogicalMapJoin &owner) : owner_(owner) { swap(); }
        ~JoinAccess() { swap(); }
    private:
        void swap() {
            owner_.children.swap(owner_.join_->children);
            size_t index = 0;
            for (auto &condition : owner_.join_->conditions) {
                if (condition.IsComparison()) {
                    owner_.expressions[index++].swap(condition.LeftReference());
                    owner_.expressions[index++].swap(condition.RightReference());
                } else owner_.expressions[index++].swap(condition.JoinExpressionReference());
            }
        }
        LogicalMapJoin &owner_;
    };
    d::TableIndex output_index_;
    d::unique_ptr<d::LogicalComparisonJoin> join_;
};
// Only the optional late filter pass sees these native Joins. A projection
// preserves each frozen Join's public bindings while the pass follows its
// optimized children. Restore wrappers in reverse order, including on errors.
class MapJoinFilterView {
public:
    explicit MapJoinFilterView(d::unique_ptr<d::LogicalOperator> &slot) : slot_(slot) {
        auto &map = static_cast<LogicalMapJoin &>(*slot);
        d::vector<d::unique_ptr<d::Expression>> expressions;
        {
            LogicalMapJoin::JoinAccess access(map);
            const auto bindings = map.join_->GetColumnBindings();
            for (size_t i = 0; i < bindings.size(); ++i)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(map.types[i], bindings[i]));
        }
        auto projection = d::make_uniq<d::LogicalProjection>(map.output_index_, std::move(expressions));
        projection->types = map.types;
        projection->children.reserve(1);
        access_ = std::make_unique<LogicalMapJoin::JoinAccess>(map);
        owner_ = std::move(slot);
        projection->children.push_back(std::move(map.join_));
        slot = std::move(projection);
    }
    ~MapJoinFilterView() {
        auto &map = static_cast<LogicalMapJoin &>(*owner_);
        map.join_ = d::unique_ptr_cast<d::LogicalOperator, d::LogicalComparisonJoin>(std::move(slot_->children[0]));
        access_.reset();
        slot_ = std::move(owner_);
    }
private:
    d::unique_ptr<d::LogicalOperator> &slot_;
    d::unique_ptr<d::LogicalOperator> owner_;
    std::unique_ptr<LogicalMapJoin::JoinAccess> access_;
};
void finalize_native_scan_filters(d::OptimizerExtensionInput &input, d::unique_ptr<d::LogicalOperator> &root) {
    if (d::Optimizer::OptimizerDisabled(input.context, d::OptimizerType::JOIN_FILTER_PUSHDOWN)) return;
    struct Views {
        std::vector<std::unique_ptr<MapJoinFilterView>> items;
        ~Views() { while (!items.empty()) items.pop_back(); }
    } views;
    const auto expose = [&](const auto &self, d::unique_ptr<d::LogicalOperator> &op) -> void {
        if (op->type == d::LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR &&
            op->Cast<d::LogicalExtensionOperator>().GetExtensionName() == "lemo_map_join")
            views.items.push_back(std::make_unique<MapJoinFilterView>(op));
        for (auto &child : op->children) self(self, child);
    };
    expose(expose, root);
    // Ordinary native Joins already received this pass in DuckDB. Only plans
    // containing frozen selected Joins require the late adaptation.
    if (views.items.empty()) return;
    d::JoinFilterPushdownOptimizer filters(input.optimizer);
    filters.VisitOperator(*root);
    std::map<d::TableIndex, d::LogicalGet *> scans;
    const auto collect = [&](const auto &self, d::LogicalOperator &op) -> void {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
            auto &get = op.Cast<d::LogicalGet>();
            if (!scans.emplace(get.table_index, &get).second)
                throw std::invalid_argument("native scan filter has ambiguous table binding");
        }
        for (auto &child : op.children) self(self, *child);
    };
    collect(collect, *root);
    const auto verify = [&](const auto &self, d::LogicalOperator &op) -> void {
        if (op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto &join = op.Cast<d::LogicalComparisonJoin>();
            if (join.filter_pushdown) for (const auto &probe : join.filter_pushdown->probe_info)
                for (const auto &column : probe.columns) {
                    const auto &binding = column.probe_column_index;
                    const auto scan = scans.find(binding.table_index);
                    if (scan == scans.end() || scan->second->dynamic_filters != probe.dynamic_filters ||
                        binding.column_index.GetIndex() >= scan->second->GetColumnIds().size())
                        throw std::invalid_argument("native scan filter target differs from final scan layout");
                    auto &get = *scan->second;
                    if (!get.GetColumnType(get.GetColumnIndex(binding)).EqualsIncludingCollation(column.storage_type))
                        throw std::invalid_argument("native scan filter type differs from final scan layout");
                }
        }
        for (auto &child : op.children) self(self, *child);
    };
    verify(verify, *root);
}
void lower_map_joins(d::unique_ptr<d::LogicalOperator> &root) {
    // Extension statistics propagation only visits children. Give selected
    // Joins a separate output binding domain so child non-null statistics
    // cannot leak through an outer Join's null-extended output.
    d::idx_t next_index = 0;
    std::function<void(d::LogicalOperator &)> collect = [&](auto &op) {
        for (const auto index : op.GetTableIndex()) next_index = std::max(next_index, index.index + 1);
        for (const auto &binding : op.GetColumnBindings()) next_index = std::max(next_index, binding.table_index.index + 1);
        for (auto &child : op.children) collect(*child);
    };
    collect(*root);
    std::function<void(d::unique_ptr<d::LogicalOperator> &, d::BindingReplacementGraph &)> rewrite;
    rewrite = [&](auto &op, auto &replacements) {
        const auto old_output = op->GetColumnBindings();
        for (d::idx_t i = 0; i < op->children.size(); ++i)
            d::ColumnBindingRewrite::RewriteChild(op, i, rewrite);
        if (op->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
            op = d::make_uniq<LogicalMapJoin>(std::move(op), d::TableIndex(next_index++));
        const auto output = op->GetColumnBindings();
        if (old_output.size() != output.size()) throw std::invalid_argument("selected Join output layout changed");
        for (size_t i = 0; i < output.size(); ++i)
            if (old_output[i] != output[i]) replacements.Add(old_output[i], output[i]);
    };
    d::BindingReplacementGraph replacements;
    rewrite(root, replacements);
}

}
void prepare_native_scan_filters(d::Connection &connection) {
    // Definitions are shared by the database; callbacks carry no task state.
    // Keep registration idempotent across the Worker instance's connections.
    static std::mutex registration_mutex;
    std::lock_guard<std::mutex> guard(registration_mutex);
    auto &manager = d::ExtensionCallbackManager::Get(*connection.context);
    {
        for (const auto &extension : manager.OptimizerExtensions())
            if (extension.optimize_function == finalize_native_scan_filters) return;
    }
    d::OptimizerExtension extension;
    extension.optimize_function = finalize_native_scan_filters;
    manager.Register(std::move(extension));
}
} // namespace lemo
