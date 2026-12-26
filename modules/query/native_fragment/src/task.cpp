#include "lemo/native_planning/offset.hpp"
#include "task_internal.hpp"
#include <duckdb/planner/operator/logical_sample.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/parsed_data/sample_options.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/rows_functions.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/column/column_data_scan_states.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/parser/query_node/set_operation_node.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/comparison_expression.hpp>
#include <duckdb/parser/expression/conjunction_expression.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include "lemo/native_planning/state.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include <duckdb/common/multi_file/multi_file_states.hpp>
#include <duckdb/common/multi_file/multi_file_reader.hpp>
#include <duckdb/common/multi_file/multi_file_function.hpp>
#include "lemo/native_planning/detail/row_domains.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/duckdb/types.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
#include <duckdb/parser/expression/columnref_expression.hpp>
namespace lemo {
namespace d = duckdb;
using namespace native_task_detail;
namespace native_task_detail {
// Tail is an explicit capability wrapper over an independently checked input.
// DuckDB owns the streaming ordinal, bounded TopN state, sorting and spill.
d::unique_ptr<d::LogicalOperator> native_tail_plan(d::Connection &connection,
        d::unique_ptr<d::LogicalOperator> input, uint64_t limit) {
    input->ResolveOperatorTypes();
    const auto payload = input->GetColumnBindings();
    const auto types = input->types;
    uint64_t next = 0;
    const auto remember = [&](d::TableIndex index) {
        if (index.index >= std::numeric_limits<uint64_t>::max() - 2)
            throw std::invalid_argument("Tail native table index domain exhausted");
        next = std::max(next, index.index + 1);
    };
    std::function<void(d::LogicalOperator &)> inspect = [&](d::LogicalOperator &node) {
        for (const auto &index : node.GetTableIndex()) remember(index);
        for (const auto &binding : node.GetColumnBindings()) remember(binding.table_index);
        for (auto &child : node.children) inspect(*child);
    };
    inspect(*input);
    const d::TableIndex ordinal_index(next++), projection_index(next++);
    d::unique_ptr<d::BoundWindowExpression> ordinal;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier("row_number")));
        d::FunctionBinder binder(*connection.context); d::ErrorData error;
        d::vector<d::LogicalType> orders, argument_orders;
        ordinal = binder.BindWindowFunction(entry, {}, error, orders, argument_orders);
        if (!ordinal) error.Throw();
        if (!ordinal || !ordinal->WindowFunction() || ordinal->AggregateFunction() || ordinal->BindInfo() ||
            ordinal->WindowFunction()->window_enum != d::RowNumberFun::GetFunction().window_enum ||
            ordinal->GetReturnType() != d::LogicalType::BIGINT)
            throw std::invalid_argument("Tail requires the fixed native ROW_NUMBER builtin");
        ordinal->WindowStartMutable() = d::WindowBoundary::UNBOUNDED_PRECEDING;
        ordinal->WindowEndMutable() = d::WindowBoundary::CURRENT_ROW_ROWS;
    });
    auto window = d::make_uniq<d::LogicalWindow>(ordinal_index);
    window->expressions.push_back(std::move(ordinal)); window->children.push_back(std::move(input));
    window->ResolveOperatorTypes();
    d::vector<d::BoundOrderByNode> descending;
    descending.emplace_back(d::OrderType::DESCENDING, d::OrderByNullType::NULLS_LAST,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, d::ColumnBinding(ordinal_index, d::ProjectionIndex(0))));
    auto last = d::make_uniq<d::LogicalTopN>(std::move(descending), limit, 0);
    last->children.push_back(std::move(window)); last->ResolveOperatorTypes();
    d::vector<d::BoundOrderByNode> ascending;
    ascending.emplace_back(d::OrderType::ASCENDING, d::OrderByNullType::NULLS_LAST,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, d::ColumnBinding(ordinal_index, d::ProjectionIndex(0))));
    auto ordered = d::make_uniq<d::LogicalOrder>(std::move(ascending));
    ordered->children.push_back(std::move(last)); ordered->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> columns;
    for (size_t i = 0; i < payload.size(); ++i)
        columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i], payload[i]));
    auto result = d::make_uniq<d::LogicalProjection>(projection_index, std::move(columns));
    result->children.push_back(std::move(ordered)); result->ResolveOperatorTypes();
    return result;
}

d::unique_ptr<d::LogicalOperator> restore_task_node(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const RegionPlans &internal, bool metadata, std::map<d::TableIndex,uint32_t> *shared_references,
    std::optional<uint32_t> sample_partition, RegionIndexes *indexes,
    const TaskComputationBase *checked) {
    if (checked && &checked->fragment() != &fragment)
        throw std::invalid_argument("native node computation cache mismatch");
    if (is_native_sample(fragment)) {
        const auto owned = checked ? nullptr : make_task_computation_base(fragment);
        const auto &base = checked ? *checked : *owned;
        const auto &sample = base.sample().value();
        if (!metadata && (!sample_partition || *sample_partition >= sample.partitions))
            throw std::invalid_argument("Sample has a missing or foreign input Partition");
        const auto &child = base.children().front();
        auto input = restore_task_node(connection, child->fragment(), inputs, internal, metadata,
            shared_references, {}, nullptr, child.get());
        if (metadata) return input;
        if (sample.fraction == 1) return input;
        if (sample.fraction == 0) {
            auto empty = d::make_uniq<d::LogicalFilter>(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
            empty->children.push_back(std::move(input)); empty->ResolveOperatorTypes(); return empty;
        }
        auto options = d::make_uniq<d::SampleOptions>(); options->method = d::SampleMethod::BERNOULLI_SAMPLE;
        options->is_percentage = true; options->sample_size = d::Value::DOUBLE(sample.fraction * 100);
        options->repeatable = true; options->SetSeed(uint64_t(sample.seed) + *sample_partition);
        auto result = d::make_uniq<d::LogicalSample>(std::move(options), std::move(input));
        result->ResolveOperatorTypes(); return result;
    }
    if (!checked) validate_native_task_fragment(fragment);
    if (is_native_tail(fragment)) {
        const auto program = decode_native_tail(fragment);
        return native_tail_plan(connection, restore_task_node(connection, program.input, inputs, internal,
            metadata, shared_references, {}), program.limit);
    }
    if (is_native_region(fragment)) {
        return restore_execution_region(connection, fragment, inputs, metadata);
    }
    std::vector<NativeFragmentInput> bindings;
    RestoreInputs restore;
    restore.indexes = indexes;
    TaskFragmentReader reader(connection, fragment);
    for (auto definition : reader.sources()) {
        const auto port=definition.port;
        register_native_fragment_source(connection, definition);
        const auto upstream = internal.find(port);
        if (upstream != internal.end()) {
            NativeFragmentInput binding; binding.source = std::move(definition); binding.logical = upstream->second;
            bindings.push_back(std::move(binding)); continue;
        }
        if (metadata) {
            bindings.push_back({std::move(definition), connection.TableFunction(native_source_function(port))->GetQueryNode()});
            continue;
        }
        const NativeFileInput *input = nullptr;
        for (const auto &candidate : inputs) if (candidate.port == port) {
            if (input) throw std::invalid_argument("duplicate native file input");
            input = &candidate;
        }
        if (!input || (input->empty ? !input->locations.empty() : input->locations.empty()))
            throw std::invalid_argument("invalid native file input");
        if(!input->ranges.empty() && input->ranges.size()!=input->locations.size())
            throw std::invalid_argument("native range binding count mismatch");
        for(const auto &range:input->ranges)if(range && (input->empty || range->begin>=range->end || range->end>uint64_t(INT64_MAX)))
            throw std::invalid_argument("invalid native range binding");
        NativeFragmentInput binding;binding.source=definition;
        if(input->empty)binding.query=empty_file_query(definition);
        else if (std::any_of(definition.types.begin(), definition.types.end(), native_value_codec_type)) {
            if (indexes) indexes->enabled = false;
            if (input->native_catalogs.empty()) binding.query = private_file_query(connection, definition, *input);
            else binding.logical = mixed_private_file_plan(connection, definition, *input);
        } else {
            // Registration may acquire the connection lock. Bind the scan in
            // the restore transaction only after the fragment owns its indexes.
            prepare_file_functions(connection, definition, *input);
            restore.files.emplace(port, input);
        }
        bindings.push_back(std::move(binding));
    }
    if (!metadata && bindings.size() != inputs.size() + internal.size()) throw std::invalid_argument("unused native file input");
    auto root = reader.restore(bindings, shared_references, restore);
    return root;
}
}
d::unique_ptr<d::LogicalOperator> native_task_detail::restore_task_tree(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const NativeTaskOutputFactory &outputs, std::shared_ptr<const TaskComputationBase> computation,
    std::optional<uint32_t> collection_partition, std::optional<uint32_t> range_partition,
    std::optional<uint32_t> input_partition, std::optional<NativeRegionRecipeSelection> region_recipe,
    std::optional<uint32_t> sample_partition) {
    if(computation && &computation->fragment()!=&fragment && !same_native_task_fragment(computation->fragment(),fragment))
        throw std::invalid_argument("native computation cache mismatch");
    if (region_recipe) {
        if (!computation || !inputs.empty() || collection_partition || range_partition || input_partition)
            throw std::invalid_argument("native direct Region selection requires its checked inputless computation");
        const auto actual = qualify_native_region_recipe(*computation, region_recipe->partitions, region_recipe->partition);
        if (actual.computation_identity != region_recipe->computation_identity)
            throw std::invalid_argument("native direct Region selection has a foreign computation identity");
    }
    const bool range_transform=is_native_range_sample(fragment) || is_native_range_map(fragment);
    if(bool(input_partition)!=range_transform)
        throw std::invalid_argument("native Range transform has a missing or foreign Partition");
    if(input_partition) {
        if(!computation)computation=make_task_computation_base(fragment);
        const auto &sample=computation->range_sample();
        const auto &map=computation->range_map();
        const uint32_t count=sample?sample->partitions:map->input_partitions;
        if(collection_partition || range_partition || (!is_native_range_external(fragment) && !is_native_range_general(fragment) && !inputs.empty()) || *input_partition>=count ||
            computation->children().size()!=1)
            throw std::invalid_argument("invalid native Range transform input domain");
        const auto &checked=computation->children().front();
        const auto &child=checked->fragment();
        auto input=std::make_shared<NativeLogicalPlan>();
        input->root=restore_task_tree(connection,child,inputs, {}, checked,
            child.collection_partitions?input_partition:std::optional<uint32_t>{},
            child.range_input?input_partition:std::optional<uint32_t>{}, {}, {}, {});
        if(child.offset || child.rank)bind_native_task_partition(*input->root,*input_partition);
        input->types=input->root->types;
        for(const auto &field:child.output_schema)input->names.emplace_back(field.name);
        return sample?native_range_sample_plan(connection,std::move(input),*sample,*input_partition).root:
            native_range_map_plan(connection,std::move(input),*map).root;
    }
    if(bool(range_partition)!=bool(fragment.range_input) ||
        (range_partition && *range_partition>=fragment.range_input->partitions))
        throw std::invalid_argument("native Range Task has a missing or foreign Partition");
    if (bool(collection_partition) != bool(fragment.collection_partitions) ||
        (collection_partition && *collection_partition >= fragment.collection_partitions))
        throw std::invalid_argument("native collection Task has a missing or foreign Partition");
    if (is_native_region(fragment)) {
        return restore_execution_region(connection,fragment,inputs,false,outputs,
            computation.get(),region_recipe,sample_partition);
    }
    auto root = restore_task_node(connection, fragment, inputs, {}, false);
    if(range_partition)connection.context->RunFunctionInTransaction([&] {
        bind_native_range_partition(*root,*fragment.range_input,*range_partition,fragment.format_version==71,fragment.format_version==75,fragment.format_version==79,fragment.format_version==81);
    });
    if (collection_partition) {
        // The immutable Stage recipe is shared. Only this Task's actual
        // Partition is exposed to DuckDB execution, like RDD.iterator(split).
        connection.context->RunFunctionInTransaction([&] {
            auto &scan = native_collection_partition_scan(*root, fragment.collection_partitions,fragment.format_version==70,fragment.format_version==74,fragment.format_version==78,fragment.format_version==80).Cast<d::LogicalColumnDataGet>();
            const auto rows = scan.collection->Count();
            const uint64_t count = fragment.collection_partitions, index = *collection_partition;
            const auto begin = (index * rows) / count, end = ((index + 1) * rows) / count;
            auto selected = d::make_uniq<d::ColumnDataCollection>(*connection.context, scan.chunk_types);
            d::ColumnDataScanState state;
            scan.collection->InitializeScan(state);
            d::DataChunk source;
            scan.collection->InitializeScanChunk(source);
            uint64_t consumed = 0;
            while (consumed < end && scan.collection->Scan(state, source)) {
                const auto skip = std::min<uint64_t>(begin > consumed ? begin - consumed : 0, source.size());
                const auto take = std::min<uint64_t>(end > consumed + skip ? end - consumed - skip : 0, source.size() - skip);
                consumed += source.size();
                if (!take) continue;
                d::DataChunk view, owned;
                view.InitializeEmpty(scan.chunk_types);
                view.Slice(source, d::idx_t(skip), d::idx_t(skip + take));
                owned.Initialize(*connection.context, scan.chunk_types);
                view.Copy(owned);
                owned.SetChildCardinality(d::idx_t(take));
                selected->Append(owned);
            }
            if (selected->Count() != end - begin)
                throw std::invalid_argument("native collection Partition cardinality differs");
            scan.collection->Swap(*selected);
            scan.estimated_cardinality = end - begin;
            scan.has_estimated_cardinality = true;
            root->estimated_cardinality = end - begin;
            root->has_estimated_cardinality = true;
        });
    }
    return root;
}

namespace {
bool order_independent(const d::Expression &expr) {
    return !expr.IsVolatile() && !expr.CanThrow();
}

bool join_consumes_unordered_inputs(const d::LogicalComparisonJoin &join) {
    // SINGLE can select a first match. Preserve evaluation order for
    // observable predicates as well, including arbitrary ON conditions.
    if (join.join_type == d::JoinType::SINGLE) return false;
    for (const auto &condition : join.conditions) {
        if (condition.IsComparison()) {
            if (!order_independent(condition.GetLHS()) || !order_independent(condition.GetRHS())) return false;
        } else if (!order_independent(condition.GetJoinExpression())) return false;
    }
    return true;
}

// Distribution, source bindings and ordered-fragment proofs have already
// been checked. A relational Join consumes bags, even when its distributed
// plan used the ordered Join representation. Never carry that fact across
// a Limit, Window, sample, CTE, sink or other order-sensitive boundary.
void remove_join_input_sorts(d::unique_ptr<d::LogicalOperator> &node, bool unordered = false) {
    using Type = d::LogicalOperatorType;
    if (unordered && node->type == Type::LOGICAL_ORDER_BY) {
        const auto &order = node->Cast<d::LogicalOrder>();
        if (!order.HasProjectionMap() && std::all_of(order.orders.begin(), order.orders.end(), [](const auto &key) {
                return key.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF;
            })) {
            auto child = std::move(node->children.at(0));
            node = std::move(child);
            remove_join_input_sorts(node, true);
            return;
        }
    }
    bool inputs_unordered = false;
    if (node->type == Type::LOGICAL_COMPARISON_JOIN) {
        inputs_unordered = join_consumes_unordered_inputs(node->Cast<d::LogicalComparisonJoin>());
    } else if (unordered && (node->type == Type::LOGICAL_PROJECTION || node->type == Type::LOGICAL_FILTER)) {
        inputs_unordered = std::all_of(node->expressions.begin(), node->expressions.end(),
            [](const auto &expr) { return order_independent(*expr); });
    }
    for (auto &child : node->children) remove_join_input_sorts(child, inputs_unordered);
}
} // namespace

d::unique_ptr<d::LogicalOperator> restore_native_task(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const NativeTaskOutputFactory &outputs, std::shared_ptr<const TaskComputationBase> computation,
    std::optional<uint32_t> collection_partition, std::optional<uint32_t> range_partition,
    std::optional<uint32_t> input_partition, std::optional<NativeRegionRecipeSelection> region_recipe,
    std::optional<uint32_t> sample_partition) {
    auto root = restore_task_tree(connection, fragment, inputs, outputs, std::move(computation), collection_partition,
        range_partition, input_partition, region_recipe, sample_partition);
    remove_join_input_sorts(root);
    return root;
}
} // namespace lemo
