#include "physical_builder.hpp"
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <limits>

namespace cspark::native_physical {
namespace d = duckdb;
namespace p = physical;
p::NodeDescription SharedRegionBuilder::shared_description(p::OutputRef producer, p::Columns columns,
                                     p::DraftPhysicalPlan &draft, p::InputKind kind,
                                     const std::string &reason) {
    p::NodeDescription description;
    description.id = ctx_.services.node_id();
    description.outputs = {ctx_.services.output(std::move(columns))};
    description.logical.reason = reason;
    p::InputPort input;
    input.port = 0;
    input.producer = producer;
    input.kind = kind;
    input.columns = draft.plan().output(producer).columns;
    for (size_t i = 0; i < input.columns.size(); ++i)
        input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
    description.inputs.push_back(std::move(input));
    return description;
}

std::optional<p::OutputRef> SharedRegionBuilder::build(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                        const std::vector<uint32_t> &path) {
    if (op.type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
        auto &cte = op.Cast<d::LogicalMaterializedCTE>();
        require(op.children.size() == 2, "materialized CTE requires producer and continuation");
        if (!cte.correlated_columns.empty())
            unavailable("correlated materialized CTE requires an explicitly closed domain");
        const auto index = cte.table_index.index;
        require(!bindings_.count(index), "materialized CTE index has multiple producers");
        auto producer_path = path;
        producer_path.push_back(0);
        const auto producer = ctx_.services.build(*op.children[0], draft, std::move(producer_path));
        require(draft.plan().output(producer).columns.size()==op.children[0]->types.size(),
            "CTE producer physical/native width differs: " + std::to_string(draft.plan().output(producer).columns.size()) +
            "/" + std::to_string(op.children[0]->types.size()));
        auto description = shared_description(producer, draft.plan().output(producer).columns,
            draft, p::InputKind::Data, "native materialized CTE " + cte.ctename.GetIdentifierName());
        require(next_shared_ && next_shared_ < std::numeric_limits<uint64_t>::max(), "shared identity exhausted");
        const auto shared = p::SharedId(next_shared_++);
        const p::OutputRef boundary{description.id, 0};
        auto boundary_node = std::make_unique<p::SharedBoundaryNode>(std::move(description), p::SharedSpec{shared, true});
        ctx_.services.freeze(*boundary_node); draft.add_node(std::move(boundary_node));
        bindings_.emplace(index, SharedCTEBinding{shared, boundary, 1});
        auto consumer_path = path;
        consumer_path.push_back(1);
        const auto result = ctx_.services.build(*op.children[1], draft, std::move(consumer_path));
        if (bindings_.at(index).next_occurrence == 1)
            unavailable("materialized CTE without a retained read requires an explicit evaluation boundary");
        // DuckDB's materialized CTE wrapper returns the continuation's bindings;
        // it is not another computation over the producer and continuation.
        return result;
    }
    if (op.type != d::LogicalOperatorType::LOGICAL_CTE_REF) return std::nullopt;
    auto &ref = op.Cast<d::LogicalCTERef>();
    require(op.children.empty(), "CTE reference cannot have children");
    if (ref.is_recurring || ref.correlated_columns)
        unavailable("recursive or correlated CTE read requires an explicitly supported domain");
    const auto found = bindings_.find(ref.cte_index.index);
    if (found == bindings_.end())
        unavailable("CTE reference has no preceding materialized producer");
    auto &binding = found->second;
    auto columns = draft.plan().output(binding.producer).columns;
    const auto types = boundary_types(op);
    require(types.size() == columns.size(),
        "CTE read width differs from its materialized producer: " + std::to_string(types.size()) + "/" + std::to_string(columns.size()));
    for (size_t i = 0; i < columns.size(); ++i) {
        require(types[i].EqualsIncludingCollation(columns[i].type) &&
            comparison(op.types[i]).domain == columns[i].comparison.domain &&
            comparison(op.types[i]).collation == columns[i].comparison.collation,
            "CTE read type or comparison differs from its materialized producer");
        // DuckDB CTERefPruner compacts types and bindings but retains bound_columns.
        // Execution identity comes from the compact slot; retain producer labels.
    }
    require(binding.next_occurrence && binding.next_occurrence < std::numeric_limits<uint64_t>::max(),
        "shared CTE occurrence identity exhausted");
    const auto occurrence = binding.next_occurrence++;
    // Every CTE reference is a distinct relation binding. Equal source columns
    // remain equal within this occurrence, but not across independently read rows.
    std::map<p::ValueId, p::ValueId> read_values;
    for (size_t i = 0; i < columns.size(); ++i) {
        auto &column = columns[i];
        const auto source_value = column.value;
        auto found_value = read_values.find(source_value);
        if (found_value == read_values.end())
            found_value = read_values.emplace(source_value, ctx_.services.value_id()).first;
        column.value = found_value->second;
        ctx_.register_type(column.value, op.types[i]);
    }
    auto description = shared_description(binding.producer, std::move(columns), draft,
        p::InputKind::Shared, "native materialized CTE read occurrence " + std::to_string(occurrence));
    const p::OutputRef result{description.id, 0};
    auto read_node = std::make_unique<p::SharedReadNode>(std::move(description), p::SharedReadSpec{binding.shared, occurrence});
    ctx_.services.freeze(*read_node); draft.add_node(std::move(read_node));
    // Materialization has no cross-Stage row-order proof. In particular, do not
    // copy the producer's semantic_order into this newly bound CTE occurrence.
    return result;
}

}
