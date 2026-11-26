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
#include <duckdb/planner/planner.hpp>
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/scan_preparation.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include <duckdb/common/multi_file/multi_file_states.hpp>
#include <duckdb/common/multi_file/multi_file_reader.hpp>
#include <duckdb/common/multi_file/multi_file_function.hpp>
#include "row_domains.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/duckdb/types.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/execution/column_binding_resolver.hpp>
#include <duckdb/execution/operator/projection/physical_projection.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/optimizer/join_filter_pushdown_optimizer.hpp>
#include <duckdb/execution/operator/join/join_filter_pushdown.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>

namespace lemo {
namespace {
namespace d = duckdb;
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
NativeFragmentSource native_source(const NativeTaskSource &source) {
    NativeFragmentSource result; result.port = source.port; result.identity = source.identity;
    for (const auto &field : source.schema) {
        result.names.push_back(field.name); result.types.push_back(decode_duckdb_type(field.type));
    }
    return result;
}
bool wire_type_matches(const DataType &wire,const d::LogicalType &type) {
    return decode_duckdb_type(wire).EqualsIncludingCollation(native_boundary_storage_type(type));
}
std::vector<NativeFragmentSource> task_sources(d::Connection &connection,const NativeTaskFragment &fragment) {
    auto layout=native_fragment_layout(connection,fragment.payload);
    if(layout.sources.size()!=fragment.sources.size())throw std::invalid_argument("native I/O source count mismatch");
    for(const auto &source:fragment.sources) {
        const auto found=std::find_if(layout.sources.begin(),layout.sources.end(),[&](const auto &s){return s.port==source.port;});
        if(found==layout.sources.end() || found->identity!=source.identity || found->types.size()!=source.schema.size())
            throw std::invalid_argument("native I/O source identity/width mismatch");
        for(size_t i=0;i<source.schema.size();++i)
            if(source.schema[i].name!=found->names[i] || !wire_type_matches(source.schema[i].type,found->types[i]))
                throw std::invalid_argument("native I/O source schema mismatch");
    }
    return layout.sources;
}
NativeFragment native_fragment(d::Connection &connection,const NativeTaskFragment &fragment) {
    NativeFragment result; result.format_version = 1; result.engine_version = fragment.engine_version;
    result.metrics = fragment.metrics;
    result.payload = fragment.payload;
    const auto layout=native_fragment_layout(connection,fragment.payload);
    const bool route=fragment.range && fragment.range->role==NativeRangeRole::Route;
    const auto width=route?fragment.output_schema.size()-1:fragment.output_schema.size();
    if(layout.outputs.size()!=(route?width+2:width))throw std::invalid_argument("native I/O output width mismatch");
    for(size_t i=0;i<width;++i) {
        const auto &field=fragment.output_schema[i];
        if(!wire_type_matches(field.type,layout.outputs[i]))throw std::invalid_argument("native I/O output schema mismatch");
        result.names.push_back(field.name);result.types.push_back(layout.outputs[i]);
    }
    if(route) {
        result.names.push_back(fragment.range->sampled?"__range_key":"__range_low"); result.names.push_back(fragment.range->sampled?"__range_bounds":"__range_high");
        result.types.push_back(layout.outputs[width]); result.types.push_back(layout.outputs[width+1]);
    }
    if (fragment.format_version >= 2) {
        result.partitioning = fragment.partitioning;
        for (auto &key : result.partitioning->keys) {
            const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(), [&](const auto &s) { return s.port == key.port; });
            const auto field = std::find_if(source->schema.begin(), source->schema.end(), [&](const auto &f) { return f.id == key.field; });
            key.field = static_cast<uint32_t>(field - source->schema.begin());
        }
    }
    result.ordered_join=fragment.format_version==65 || fragment.format_version==72 || fragment.format_version==76 || fragment.format_version==77;
    result.expand=fragment.format_version==82;
    result.ordered_window_candidates=fragment.format_version==89;
    result.ordered_existence_join=fragment.format_version==76?1:fragment.format_version==77?2:0;
    result.ordered_left_join=fragment.format_version==72;
    result.composite_join_keys=fragment.format_version==51 || fragment.format_version==60;
    result.composite_join_reuse=fragment.format_version==60;
    result.composite_window_keys=fragment.format_version==55 || (fragment.format_version==61 && fragment.partitioning.keys.size()>1);
    result.window_lineage=fragment.format_version==61;
    result.composite_distinct_keys=fragment.format_version==57 || fragment.format_version==58 ||
        (fragment.format_version==63 && fragment.partitioning.scope==NativePartitionScope::HashDistinct && fragment.partitioning.keys.size()>1);
    result.composite_set_keys=fragment.format_version==59 || (fragment.format_version==63 && fragment.partitioning.scope==NativePartitionScope::HashSet && fragment.partitioning.keys.size()>2);
    result.dedup_lineage=fragment.format_version==63;
    result.preserved_join_lineage=fragment.format_version==50 || fragment.format_version==60;
    result.aggregate_lineage=fragment.format_version==54 || fragment.format_version==56 || fragment.format_version==62;
    result.composite_aggregate_lineage=fragment.format_version==62;
    result.output_lineage=fragment.output_lineage;
    for(auto &lineage:result.output_lineage) {
        const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
        const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==lineage.source.field;});
        const auto output=std::find_if(fragment.output_schema.begin(),fragment.output_schema.end(),[&](const auto &f){return f.id==lineage.output;});
        lineage.source.field=static_cast<uint32_t>(field-source->schema.begin());
        lineage.output=static_cast<uint32_t>(output-fragment.output_schema.begin());
    }
    result.state_codec=fragment.format_version==3 || ((fragment.format_version==5 || fragment.format_version==6 || fragment.format_version==8 || fragment.format_version==9 || fragment.format_version==10 || fragment.format_version==11 || fragment.format_version==12 || fragment.format_version==13 || fragment.format_version==14 || fragment.format_version==15 || fragment.format_version==16 || fragment.format_version==17 || fragment.format_version==22 || fragment.format_version==23 || fragment.format_version==24 || fragment.format_version==28 || fragment.format_version==29 || fragment.format_version==30 || fragment.format_version==32 || fragment.format_version==33 || fragment.format_version==35 || fragment.format_version==36 || fragment.format_version==38 || fragment.format_version==40 || fragment.format_version==42 || fragment.format_version==44 || fragment.format_version==45 || fragment.format_version==48 || fragment.format_version==49 || fragment.format_version==50 || fragment.format_version==51 || fragment.format_version==52 || fragment.format_version==53 || fragment.format_version==54 || fragment.format_version==55 || fragment.format_version==56 || fragment.format_version==57 || fragment.format_version==58 || fragment.format_version==59 || fragment.format_version==60 || fragment.format_version==61 || fragment.format_version==62 || fragment.format_version==63 || fragment.format_version==64 || fragment.format_version==66 || fragment.format_version==67) && fragment.state_codec);
    result.collection_partitions=fragment.collection_partitions;
    result.range_input=fragment.range_input;
    result.input_pipeline=fragment.format_version==70 || fragment.format_version==71;
    result.input_limits=fragment.format_version==74 || fragment.format_version==75;
    result.input_topk=fragment.format_version==78 || fragment.format_version==79;
    result.input_sort=fragment.format_version==80 || fragment.format_version==81;
    result.state_window=fragment.format_version==49;
    result.topn=fragment.topn;result.range=fragment.range;result.offset=fragment.offset;result.rank=fragment.rank;
    result.topn_codec_candidate=fragment.format_version==32;
    result.seeded_generator=fragment.format_version==41 || fragment.format_version==42;
    result.local_pipeline=fragment.format_version==39 || fragment.format_version==40 || fragment.format_version==66 || fragment.format_version==67;
    result.zero_limit=fragment.format_version==67;
    result.local_sort_lineage=fragment.format_version==66;
    result.partitioned_subquery=fragment.format_version==37 || fragment.format_version==38;
    result.ordered_distinct=fragment.format_version==36 || fragment.format_version==58;
    result.left_build_nested_loop=fragment.format_version==64;
    result.extended_nested_loop=fragment.format_version==64 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53;
    result.composition=fragment.composition;
    result.window=fragment.window;
    result.window_frames=fragment.window_frames;
    result.window_values=fragment.window_values;
    result.window_ranges=fragment.window_ranges;
    result.values=fragment.values;
    result.subqueries=fragment.subqueries;
    result.generators=fragment.generators;
    result.join_keys=fragment.join_keys;result.partition_pairs=fragment.partition_pairs;
    result.any_join=fragment.any_join;
    result.set_operations=fragment.set_operations;
    return result;
}
} // namespace
NativeFragmentSource native_source_definition(const NativeTaskSource &source) {
    return native_source(source);
}
Schema native_intermediate_schema(const d::vector<d::LogicalType> &types) {
    Schema result;
    for (const auto &type : types) {
        DataType mapped;
        try { mapped = encode_duckdb_storage_type(type); }
        catch (const UnsupportedTypeEncoding &) {
            throw std::invalid_argument("unsupported native intermediate type: " + type.ToString());
        }
        const auto id = static_cast<uint32_t>(result.size() + 1);
        result.push_back({id, "__cspark_col_" + std::to_string(id), mapped, true});
    }
    validate_storage_schema(result);
    return result;
}
static NativeTaskFragment assemble_native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    if (fragment.expand && !(fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::RowLocal &&
        fragment.partitioning->keys.empty() && fragment.output_lineage.empty() && !fragment.topn && !fragment.range &&
        !fragment.offset && !fragment.rank && !fragment.state_codec && !fragment.state_window && !fragment.composition &&
        !fragment.window && !fragment.any_join && !fragment.set_operations && !fragment.subqueries && !fragment.generators &&
        !fragment.values && !fragment.join_keys && !fragment.partition_pairs && !fragment.local_pipeline &&
        !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
        !fragment.preserved_join_lineage && !fragment.aggregate_lineage && !fragment.composite_aggregate_lineage &&
        !fragment.dedup_lineage && !fragment.window_lineage && !fragment.ordered_join && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && !fragment.window_frames &&
        !fragment.window_values && !fragment.window_ranges && !fragment.input_pipeline && !fragment.input_limits &&
        !fragment.input_topk && !fragment.input_sort && !fragment.zero_limit && !fragment.local_sort_lineage))
        throw std::invalid_argument("Expand mixed capability or missing row-local proof");
    if(fragment.local_sort_lineage && !(fragment.local_pipeline && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::RowLocal && fragment.partitioning->keys.empty() &&
        !fragment.output_lineage.empty() && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.composition && !fragment.window && !fragment.state_window && !fragment.any_join &&
        !fragment.set_operations && !fragment.subqueries && !fragment.generators && !fragment.values &&
        !fragment.join_keys && !fragment.partition_pairs && !fragment.aggregate_lineage && !fragment.window_lineage &&
        !fragment.dedup_lineage && !fragment.preserved_join_lineage && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.seeded_generator && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && !fragment.composite_aggregate_lineage))
        throw std::invalid_argument("native local Sort lineage mixed capability or missing exact proof");
    if(!fragment.local_sort_lineage && fragment.local_pipeline && !fragment.output_lineage.empty())
        throw std::invalid_argument("legacy local pipeline cannot declare output lineage");
    NativeTaskFragment result{fragment.format_version, fragment.engine_version, native_fragment_build_id,
        fragment.payload, std::move(sources), std::move(output_schema), {}};
    result.metrics = fragment.metrics;
    if (fragment.partitioning) {
        result.format_version = fragment.partitioning->scope==NativePartitionScope::HashJoinAggregate?4:fragment.state_codec?3:2;
        result.partitioning = *fragment.partitioning;
        for (auto &key : result.partitioning.keys) {
            const auto source = std::find_if(result.sources.begin(), result.sources.end(), [&](const auto &s) { return s.port == key.port; });
            if (source == result.sources.end() || key.field >= source->schema.size())
                throw std::invalid_argument("native partition source mismatch");
            key.field = source->schema[key.field].id;
        }
    }
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialGroups)result.format_version=46;
    if(fragment.topn){result.format_version=fragment.topn_codec_candidate?32:5;result.topn=fragment.topn;result.state_codec=fragment.state_codec;}
    if(fragment.composition){result.format_version=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashDistinct?7:6;result.composition=true;result.state_codec=fragment.state_codec;}
    if(fragment.ordered_distinct)result.format_version=36;
    if(fragment.window){result.format_version=fragment.window_frames?9:8;result.window_frames=fragment.window_frames;result.window=true;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.any_join){result.format_version=10;result.any_join=true;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.set_operations){result.format_version=11;result.set_operations=true;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_values){result.format_version=12;result.window_values=true;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_ranges){result.format_version=13;result.window_ranges=true;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.values){result.format_version=14;result.values=true;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.subqueries){result.format_version=15;result.subqueries=true;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.generators){result.format_version=16;result.generators=true;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.join_keys){result.format_version=17;result.join_keys=true;result.generators=fragment.generators;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.range){result.format_version=fragment.range->sampled?52:!fragment.range->output_keys.empty()?45:fragment.range->key_type_identity.empty()?19:33;result.state_codec=fragment.state_codec;result.range=fragment.range;}
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin) {
        result.format_version=fragment.state_codec?35:fragment.extended_nested_loop?34:20;
        result.state_codec=fragment.state_codec;
    }
    if(fragment.composite_join_keys) {
        result.format_version=51;result.join_keys=true;result.state_codec=fragment.state_codec;
    }
    if(!fragment.output_lineage.empty()) {
        result.format_version=fragment.preserved_join_lineage?50:fragment.state_codec?28:21;result.state_codec=fragment.state_codec;result.output_lineage=fragment.output_lineage;
        for(auto &lineage:result.output_lineage) {
            const auto source=std::find_if(result.sources.begin(),result.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
            if(source==result.sources.end() || lineage.source.field>=source->schema.size() || lineage.output>=result.output_schema.size())
                throw std::invalid_argument("native output lineage signature mismatch");
            lineage.source.field=source->schema[lineage.source.field].id;
            lineage.output=result.output_schema[lineage.output].id;
        }
    }
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::MapPipeline) result.format_version = 22;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::UnionLocal) result.format_version = 23;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::GroupedUnionLocal) result.format_version = 24;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::PartialWindow) result.format_version = fragment.ordered_window_candidates ? 89 : 25;
    if(fragment.partition_pairs){result.partition_pairs=true;result.format_version=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin?53:27;}
    if (fragment.state_codec && fragment.window && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::HashWindow) result.format_version=29;
    if (fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::HashSet ||
        (fragment.partitioning->scope==NativePartitionScope::HashDistinct && fragment.state_codec && !fragment.ordered_distinct))) result.format_version=30;
    if(fragment.partitioned_subquery)result.format_version=fragment.state_codec?38:37;
    if(fragment.local_pipeline) {result.format_version=fragment.state_codec?40:39;result.state_codec=fragment.state_codec;}
    if((fragment.input_pipeline || fragment.input_limits || fragment.input_topk || fragment.input_sort) && !fragment.range_input && !fragment.collection_partitions)
        throw std::invalid_argument("input pipeline requires its original partitioned input contract");
    if(fragment.range_input) {result.format_version=fragment.input_sort?81:fragment.input_topk?79:fragment.input_limits?75:fragment.input_pipeline?71:69;result.range_input=fragment.range_input;result.generators=true;}
    if(fragment.collection_partitions) {result.format_version=fragment.input_sort?80:fragment.input_topk?78:fragment.input_limits?74:fragment.input_pipeline?70:68;result.collection_partitions=fragment.collection_partitions;}
    if(fragment.zero_limit) {
        if(!fragment.local_pipeline || fragment.local_sort_lineage)
            throw std::invalid_argument("zero-bound capability requires an ordinary local pipeline");
        result.format_version=67;result.state_codec=fragment.state_codec;
    }
    if(fragment.ordered_left_join && !fragment.ordered_join)throw std::invalid_argument("ordered LEFT requires ordered Join capability");
    if(fragment.ordered_existence_join && (!fragment.ordered_join || fragment.ordered_left_join || fragment.ordered_existence_join>2))
        throw std::invalid_argument("ordered existence requires one exact type qualification");
    if(fragment.ordered_join) {result.format_version=fragment.ordered_existence_join?75+fragment.ordered_existence_join:fragment.ordered_left_join?72:65;result.join_keys=true;}
    if(fragment.local_sort_lineage) {result.format_version=66;result.state_codec=fragment.state_codec;}
    if(fragment.expand) {result.format_version=82;}
    if(fragment.seeded_generator) {result.format_version=fragment.state_codec?42:41;result.state_codec=fragment.state_codec;}
    if(fragment.offset) {result.format_version=fragment.state_codec?44:43;result.state_codec=fragment.state_codec;result.offset=fragment.offset;result.rank=fragment.rank;}
    if(fragment.rank){result.format_version=fragment.state_codec?48:47;result.state_codec=fragment.state_codec;result.rank=fragment.rank;}
    if(fragment.state_window){result.format_version=49;result.state_codec=fragment.state_codec;}
    if(fragment.aggregate_lineage) result.format_version=fragment.partitioning->scope==NativePartitionScope::PartialAggregate?56:54;
    if(fragment.composite_window_keys) result.format_version=55;
    if(fragment.composite_distinct_keys) result.format_version=fragment.ordered_distinct?58:57;
    if(fragment.composite_set_keys) result.format_version=59;
    if(fragment.composite_join_reuse) result.format_version=60;
    if(fragment.window_lineage) result.format_version=61;
    if(fragment.composite_aggregate_lineage) result.format_version=62;
    if(fragment.dedup_lineage) result.format_version=63;
    if(fragment.left_build_nested_loop) result.format_version=64;
    if(fragment.ordered_window_candidates && result.format_version!=89)
        throw std::invalid_argument("ordered window candidate cannot acquire another native capability");
    return result;
}
static void validate_native_task_signature(const NativeFragment &fragment, const NativeTaskFragment &result) {
    const bool route=fragment.range && fragment.range->role==NativeRangeRole::Route;
    const auto width=route?result.output_schema.size()-1:result.output_schema.size();
    if(fragment.types.size()!=(route?width+2:width))throw std::invalid_argument("native task output schema differs from compiled signature");
    for(size_t i=0;i<width;++i)
        if(result.output_schema[i].name!=fragment.names[i] || !wire_type_matches(result.output_schema[i].type,fragment.types[i]))
            throw std::invalid_argument("native task output schema differs from compiled signature");

}

NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    auto result=assemble_native_task_fragment(fragment,std::move(sources),std::move(output_schema));
    validate_native_task_fragment(result);
    validate_native_task_signature(fragment,result);
    return result;
}
std::shared_ptr<const TaskComputationBase> finalize_native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    auto result=make_task_computation_base(assemble_native_task_fragment(fragment,std::move(sources),std::move(output_schema)));
    validate_native_task_signature(fragment,result->fragment());
    return result;
}

namespace {
// A runtime-only batch adapter at an actual Shuffle output. DuckDB owns
// pipelines, CTE consumption, scheduling and error/cancellation propagation.
struct ShuffleSinkState : d::GlobalSinkState { uint64_t rows=0; };
class PhysicalShuffleSink : public d::PhysicalOperator {
public:
    PhysicalShuffleSink(d::PhysicalPlan &plan,NativeTaskOutputSink sink)
        : d::PhysicalOperator(plan,d::PhysicalOperatorType::EXTENSION,{d::LogicalType::BIGINT},1),sink_(std::move(sink)) {}
    d::unique_ptr<d::GlobalSinkState> GetGlobalSinkState(d::ClientContext &) const override {
        return d::make_uniq<ShuffleSinkState>();
    }
    bool IsSink() const override { return true; }
    bool IsSource() const override { return true; }
    bool SinkOrderDependent() const override { return true; }
    d::SinkResultType Sink(d::ExecutionContext &,d::DataChunk &batch,d::OperatorSinkInput &input) const override {
        // ParallelSink remains false. No additional collection, scheduler or
        // consumer buffer between the native pipeline and this Shuffle writer.
        sink_.append(batch);input.global_state.Cast<ShuffleSinkState>().rows+=batch.size();
        return d::SinkResultType::NEED_MORE_INPUT;
    }
protected:
    d::SourceResultType GetDataInternal(d::ExecutionContext &,d::DataChunk &chunk,d::OperatorSourceInput &) const override {
        *d::FlatVector::GetDataMutable<int64_t>(chunk.data[0])=sink_state->Cast<ShuffleSinkState>().rows;
        chunk.SetCardinality(1);return d::SourceResultType::FINISHED;
    }
private:
    NativeTaskOutputSink sink_;
};
class LogicalShuffleSink : public d::LogicalExtensionOperator {
public:
    LogicalShuffleSink(d::TableIndex index,NativeTaskOutputSink sink,d::unique_ptr<d::LogicalOperator> child)
        : index_(index),sink_(std::move(sink)) {
        child->ResolveOperatorTypes();
        const auto bindings=child->GetColumnBindings();
        for(size_t i=0;i<bindings.size();++i)expressions.push_back(
            d::make_uniq<d::BoundColumnRefExpression>(child->types[i],bindings[i]));
        children.push_back(std::move(child));types={d::LogicalType::BIGINT};
    }
    d::string GetExtensionName() const override { return "lemo_shuffle_sink"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override { return GenerateColumnBindings(index_,1); }
    d::vector<d::TableIndex> GetTableIndex() const override { return {index_}; }
    d::PhysicalOperator &CreatePlan(d::ClientContext &,d::PhysicalPlanGenerator &planner) override {
        auto *input=&planner.CreatePlan(*children[0]);
        bool identity=expressions.size()==input->GetTypes().size();
        d::vector<d::LogicalType> payload_types;
        for(size_t i=0;i<expressions.size();++i) {
            payload_types.push_back(expressions[i]->GetReturnType());
            identity=identity && expressions[i]->GetExpressionType()==d::ExpressionType::BOUND_REF &&
                expressions[i]->Cast<d::BoundReferenceExpression>().Index()==i;
        }
        if(!identity) {
            auto &projection=planner.Make<d::PhysicalProjection>(std::move(payload_types),std::move(expressions),estimated_cardinality);
            projection.children.push_back(*input);input=&projection;
        }
        auto &sink=planner.Make<PhysicalShuffleSink>(sink_);sink.children.push_back(*input);return sink;
    }
protected:
    void ResolveTypes() override { types={d::LogicalType::BIGINT}; }
private:
    d::TableIndex index_;
    NativeTaskOutputSink sink_;
};
// Parquet's LazyMultiFileList retains its binding ClientContext. Keep every
// region binding context alive for the outer query, including deferred scans.
struct RegionConnections : d::ClientContextState {
    std::vector<d::unique_ptr<d::Connection>> connections;
    void QueryEnd() override { connections.clear(); }
};
using RegionPlans = std::map<uint32_t, std::shared_ptr<NativeLogicalPlan>>;
d::unique_ptr<d::LogicalOperator> restore_task_node(d::Connection &, const NativeTaskFragment &,
    const std::vector<NativeFileInput> &, const RegionPlans &, bool,
    std::map<d::TableIndex,uint32_t> * = nullptr);
d::unique_ptr<d::LogicalOperator> restore_execution_region(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs, bool metadata,
    const NativeTaskOutputFactory &outputs = {}, const NativeTaskRegion *cached = nullptr,
    std::optional<NativeRegionRecipeSelection> recipe = {}) {
    const auto decoded = cached ? NativeTaskRegion{} : decode_native_region(fragment);
    const auto &region = cached ? *cached : decoded;
    auto lifetime = connection.context->registered_state->GetOrCreate<RegionConnections>("lemo_execution_region_connections_v1");
    lifetime->connections.clear();
    std::vector<std::shared_ptr<NativeLogicalPlan>> plans;
    std::map<uint32_t,std::shared_ptr<NativeLogicalPlan>> definitions;
    for (const auto &node : region.nodes) {
        lifetime->connections.push_back(d::make_uniq<d::Connection>(*connection.context->db));
        auto &local = *lifetime->connections.back();
        d::HTTPTransportManager::SetInterruptOwner(*local.context, *connection.context);
        if(lifetime->connections.size()>1)
            inherit_native_fragment_inputs(*lifetime->connections[lifetime->connections.size()-2],local);
        RegionPlans internal;
        std::vector<NativeFileInput> external;
        for (const auto &binding : node.inputs) {
            if (binding.node) internal.emplace(binding.port, plans.at(binding.node - 1));
            else if (!binding.nodes.empty()) {
                auto combined = std::make_shared<NativeLogicalPlan>();
                local.context->RunFunctionInTransaction([&] {
                    auto binder = d::Binder::CreateBinder(*local.context);
                    d::vector<d::unique_ptr<d::LogicalOperator>> children;
                    for (auto parent : binding.nodes) {
                        auto child = copy_native_logical_plan(*binder, *plans.at(parent - 1));
                        if (children.empty()) { combined->types=child.types; combined->names=child.names; }
                        else if (combined->types != child.types) throw std::invalid_argument("region concatenation types differ");
                        combined->shared_references.insert(child.shared_references.begin(),child.shared_references.end());
                        children.push_back(std::move(child.root));
                    }
                    combined->root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),
                        combined->types.size(),std::move(children),d::LogicalOperatorType::LOGICAL_UNION,true,false);
                    combined->root->ResolveOperatorTypes();
                });
                internal.emplace(binding.port,std::move(combined));
            } else if (metadata) {
                auto definitions=task_sources(local,node.fragment);
                auto definition=*std::find_if(definitions.begin(),definitions.end(),[&](const auto &s){return s.port==binding.port;});
                definition.port = 1024+binding.external;
                register_native_fragment_source(local,definition);
                auto query = local.TableFunction(native_source_function(definition.port))->GetQueryNode();
                auto plan = std::make_shared<NativeLogicalPlan>();
                local.context->RunFunctionInTransaction([&] {
                    auto binder = d::Binder::CreateBinder(*local.context);
                    auto bound = binder->Bind(*query);
                    plan->root = std::move(bound.plan); plan->types = std::move(bound.types); plan->names = std::move(bound.names);
                });
                internal.emplace(binding.port,std::move(plan));
            } else {
                const auto found = std::find_if(inputs.begin(), inputs.end(),
                    [&](const auto &input) { return input.port == binding.external; });
                if (found == inputs.end()) throw std::invalid_argument("region external file input missing");
                auto input = *found; input.port = binding.port; input.native_port=1024+binding.external; external.push_back(std::move(input));
            }
        }
        auto plan = std::make_shared<NativeLogicalPlan>();
        const auto partition = recipe && node.computation_identity == recipe->computation_identity ?
            std::optional<uint32_t>(recipe->partition) : node.partition_id;
        if (partition) {
            if (!external.empty() || !internal.empty()) throw std::invalid_argument("partition recipe acquired external inputs");
            plan->root = restore_native_task(local,node.fragment,{}, {}, {},
                node.fragment.collection_partitions ? partition : std::optional<uint32_t>{},
                node.fragment.range_input ? partition : std::optional<uint32_t>{});
        } else plan->root = restore_task_node(local, node.fragment, external, internal, metadata, &plan->shared_references);
        plan->types = plan->root->types;
        for (const auto &field : node.fragment.output_schema) plan->names.emplace_back(field.name);
        if (node.shared) {
            const auto token = static_cast<uint32_t>(plans.size()+1);
            definitions.emplace(token, plan);
            auto reference = std::make_shared<NativeLogicalPlan>();
            reference->types = plan->types; reference->names = plan->names;
            reference->root = d::make_uniq<d::LogicalCTERef>(d::TableIndex(0), d::TableIndex(0),
                reference->types, reference->names);
            reference->root->ResolveOperatorTypes();
            reference->shared_references.emplace(d::TableIndex(0), token);
            plan = std::move(reference);
        }
        plans.push_back(std::move(plan));
    }
    // The local optimizer must retain the selected Join associations throughout
    // the region, just as it already does for a selected broadcast Map tree.
    inherit_native_fragment_inputs(*lifetime->connections.back(),connection);
    d::unique_ptr<d::LogicalOperator> root;
    std::map<d::TableIndex,uint32_t> root_references;
    if (!metadata && outputs) {
        connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        d::vector<d::unique_ptr<d::LogicalOperator>> sinks;
        // Share the binder's index space across the independent native tails.
        for (const auto &out : region.outputs) {
            auto plan=copy_native_logical_plan(*binder,*plans.at(out.node-1));
            root_references.insert(plan.shared_references.begin(),plan.shared_references.end());
            plan.root->ResolveOperatorTypes();
            auto sink=outputs(out.port,plan.types);
            if (!sink.append) throw std::invalid_argument("missing Shuffle output sink");
            sinks.push_back(d::make_uniq<LogicalShuffleSink>(binder->GenerateTableIndex(),std::move(sink),std::move(plan.root)));
        }
        root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),1,std::move(sinks),
            d::LogicalOperatorType::LOGICAL_UNION,true);
        root->ResolveOperatorTypes();
        });
    } else {
        if (!metadata && region.outputs.size() != 1)
            throw std::invalid_argument("multi-output region requires Shuffle sinks");
        const auto selected=region.outputs.front().node-1;
        root=std::move(plans.at(selected)->root); root_references=plans.at(selected)->shared_references;
    }
    // Producer copies may rebind registered source proxies in this context.
    inherit_native_fragment_inputs(*lifetime->connections.back(),connection);
    if (!definitions.empty()) connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        // Seed the final tree before copying producers into this one index space.
        d::LogicalPlanStatement statement(std::move(root));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        root = std::move(bound.plan);
        std::map<uint32_t,NativeLogicalPlan> producers;
        std::map<uint32_t,d::TableIndex> owners;
        for (auto &entry : definitions) {
            producers.emplace(entry.first, copy_native_logical_plan(*binder, *entry.second));
            owners.emplace(entry.first, binder->GenerateTableIndex());
        }
        const auto bind_references = [&](d::LogicalOperator &tree, const std::map<d::TableIndex,uint32_t> &references) {
            size_t found = 0;
            const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
                if (op.type == d::LogicalOperatorType::LOGICAL_CTE_REF) {
                    auto &ref = op.Cast<d::LogicalCTERef>();
                    const auto entry = references.find(ref.table_index);
                    if (entry != references.end()) { ref.cte_index = owners.at(entry->second); ++found; }
                }
                for (auto &child : op.children) self(self, *child);
            };
            visit(visit,tree);
            if (found != references.size()) throw std::invalid_argument("region shared reference lost");
        };
        bind_references(*root, root_references);
        for (auto &entry : producers) bind_references(*entry.second.root, entry.second.shared_references);
        // Topological nesting gives each producer exactly one owner, including
        // producers that themselves consume an earlier shared computation.
        for (auto entry = producers.rbegin(); entry != producers.rend(); ++entry) {
            auto &producer = entry->second;
            root = d::make_uniq<d::LogicalMaterializedCTE>(d::Identifier("lemo_shared_" + std::to_string(entry->first)),
                owners.at(entry->first), producer.types.size(), std::move(producer.root), std::move(root),
                d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
        }
        root->ResolveOperatorTypes();
        if (!outputs) d::Planner::VerifyPlan(*connection.context, root);
    });
    std::vector<std::pair<const d::LogicalOperator *,size_t>> pending{{root.get(),1}};
    while (!pending.empty()) {
        const auto item = pending.back(); pending.pop_back();
        if (item.second > 1024) throw std::invalid_argument("native execution region depth limit");
        for (const auto &child : item.first->children) pending.emplace_back(child.get(),item.second + 1);
    }
    if (!metadata) prepare_native_scan_filters(connection);
    lower_map_joins(root); return root;
}
} // namespace
NativeRegionRecipeSelection qualify_native_region_recipe(const TaskComputationBase &computation,
        uint32_t partitions, uint32_t partition) {
    const auto &region = computation.region();
    const auto &fragment = computation.fragment();
    if (!region || region->version != 4 || !fragment.sources.empty() ||
            !partitions || partitions > 10000 || partition >= partitions || region->outputs.size() != 1)
        throw std::invalid_argument("native direct Region requires one bounded source recipe domain");
    uint32_t identity = 0;
    for (const auto &node : region->nodes) {
        const bool range = bool(node.fragment.range_input);
        const bool collection = bool(node.fragment.collection_partitions);
        if (!range && !collection) {
            if (node.partition_id || node.computation_identity)
                throw std::invalid_argument("native direct Region has a foreign recipe family");
            continue;
        }
        const auto count = range ? node.fragment.range_input->partitions : node.fragment.collection_partitions;
        if (identity || range == collection || !node.computation_identity || !node.partition_id ||
                *node.partition_id >= count || count != partitions || !node.inputs.empty() ||
                !node.fragment.sources.empty())
            throw std::invalid_argument("native direct Region requires one matching source recipe");
        identity = node.computation_identity;
    }
    if (!identity) throw std::invalid_argument("native direct Region has no source recipe");
    return {identity, partition, partitions};
}
NativeLogicalPlan restore_native_task_plan(d::Connection &connection,const NativeTaskFragment &fragment) {
    validate_native_task_fragment(fragment);
    if (is_native_tail(fragment)) {
        NativeLogicalPlan result;
        result.root = restore_task_node(connection, fragment, {}, {}, true, nullptr);
        result.types = result.root->types;
        for (const auto &field : fragment.output_schema) result.names.emplace_back(field.name);
        return result;
    }
    if(is_native_range_sample(fragment) || is_native_range_map(fragment)) {
        const auto checked=make_task_computation_base(fragment);
        auto input=std::make_shared<NativeLogicalPlan>(restore_native_task_plan(connection,checked->children().front()->fragment()));
        return checked->range_sample()?native_range_sample_plan(connection,std::move(input),*checked->range_sample(),0):
            native_range_map_plan(connection,std::move(input),*checked->range_map());
    }
    if (is_native_region(fragment)) {
        NativeLogicalPlan result; result.root = restore_execution_region(connection, fragment, {}, true);
        result.types = result.root->types;
        for (const auto &field : fragment.output_schema) result.names.emplace_back(field.name);
        return result;
    }
    std::vector<NativeFragmentInput> inputs;
    for(auto definition:task_sources(connection,fragment)) {
        register_native_fragment_source(connection,definition);
        auto query=connection.TableFunction(native_source_function(definition.port))->GetQueryNode();
        inputs.push_back({std::move(definition),std::move(query)});
    }
    NativeLogicalPlan result;
    result.root=restore_native_fragment(connection,native_fragment(connection,fragment),inputs);
    if(fragment.range && fragment.range->role==NativeRangeRole::Route) {
        for(size_t i=0;i<fragment.range->bucket_column;++i)result.names.emplace_back(fragment.output_schema[i].name);
        result.names.emplace_back(fragment.range->sampled?"__range_key":"__range_low");result.names.emplace_back(fragment.range->sampled?"__range_bounds":"__range_high");
    } else for(const auto &field:fragment.output_schema)result.names.emplace_back(field.name);
    result.types=result.root->types;
    return result;
}
namespace {
// Construct only an AST. TableFunctionRelation normally binds eagerly in its
// constructor; the caller below owns the single explicit native bind.
d::named_parameter_map_t parquet_options(const NativeFragmentSource &definition,const Schema &mapping,bool ranged) {
    d::named_parameter_map_t options;
    if(ranged)options["file_row_number"]=d::Value::BOOLEAN(true);
    if(mapping.empty())return options;
    d::vector<d::Value> keys,values;
    for(size_t i=0;i<definition.names.size();++i) {
        const auto found=std::find_if(mapping.begin(),mapping.end(),[&](const auto &field){return field.name==definition.names[i];});
        if(found==mapping.end() || !found->id || found->id>INT32_MAX || decode_duckdb_type(found->type)!=definition.types[i])
            throw std::invalid_argument("Iceberg projection differs from fixed source");
        keys.push_back(d::Value::INTEGER(found->id));
        values.push_back(d::Value::STRUCT({{"name",d::Value(definition.names[i])},{"type",d::Value(definition.types[i].ToString())},{"default_value",d::Value()}}));
    }
    const auto value_type=values.front().type();
    options["schema"]=d::Value::MAP(d::LogicalType::INTEGER,value_type,std::move(keys),std::move(values));
    options["hive_partitioning"]=d::Value::BOOLEAN(false);return options;
}
d::unique_ptr<d::QueryNode> parquet_query(d::Connection &connection,const std::string &path,bool ranged,const NativeFragmentSource &definition,const Schema &mapping) {
    if(path.empty() || path.find('\0')!=std::string::npos)throw std::invalid_argument("invalid native file location");
    auto options=parquet_options(definition,mapping,ranged);
    d::TableFunctionRelation relation(connection.context,"read_parquet",{d::Value(path)},std::move(options),nullptr,false);
    return relation.GetQueryNode();
}
d::unique_ptr<d::QueryNode> parquet_collection_query(d::Connection &connection,const std::vector<std::string> &paths,const NativeFragmentSource &definition,const Schema &mapping) {
    d::vector<d::Value> values;
    for(const auto &path:paths) {
        if(path.empty() || path.find('\0')!=std::string::npos)throw std::invalid_argument("invalid native file location");
        values.emplace_back(path);
    }
    d::TableFunctionRelation relation(connection.context,"read_parquet",{d::Value::LIST(d::LogicalType::VARCHAR,std::move(values))},parquet_options(definition,mapping,false),nullptr,false);
    return relation.GetQueryNode();
}
d::unique_ptr<d::QueryNode> empty_file_query(const NativeFragmentSource &definition) {
    auto select=d::make_uniq<d::SelectNode>();select->from_table=d::make_uniq<d::EmptyTableRef>();
    select->where_clause=d::ConstantExpression::Boolean(false);
    for(size_t i=0;i<definition.types.size();++i) {
        auto value=d::ConstantExpression::FromValue(d::Value(definition.types[i]));
        value->SetAlias(d::Identifier(definition.names[i]));select->select_list.push_back(std::move(value));
    }
    return std::move(select);
}
void check_file_columns(const NativeFragmentSource &definition,const d::BoundStatement &bound,bool ranged,bool storage) {
    if(bound.types.size()!=definition.types.size()+(ranged?1:0))throw std::invalid_argument("native file physical schema width mismatch");
    for(size_t column=0;column<definition.types.size();++column) {
        const auto expected=storage?native_boundary_storage_type(definition.types[column]):definition.types[column];
        if(bound.names[column]!=d::Identifier(definition.names[column]) || !bound.types[column].EqualsIncludingCollation(expected))
            throw std::invalid_argument("native file physical schema mismatch");
    }
}
NativeFilePreparation::File *prepared_file(const NativeFileInput &input,size_t index) {
    if(input.physical_files.empty())return nullptr;
    if(!input.preparation || input.physical_files.size()!=input.locations.size())
        throw std::invalid_argument("invalid physical input preparation identity");
    const auto &identity=input.physical_files[index];
    return identity?&input.preparation->files[identity]:nullptr;
}
// Inspect every physical root through the pinned native reader, without
// constructing N throwaway SQL binders or replacing multi-file scheduling.
void check_collection_files(d::Connection &connection,const NativeFragmentSource &definition,
    const NativeFileInput &input,d::BoundStatement &bound,bool storage) {
    auto *op=bound.plan.get();
    while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children.front().get();
    if(op->type!=d::LogicalOperatorType::LOGICAL_GET)throw std::invalid_argument("native Parquet source binding shape");
    auto &bind=op->Cast<d::LogicalGet>().bind_data->Cast<d::MultiFileBindData>();
    auto options=bind.interface->InitializeOptions(*connection.context,nullptr);
    for(size_t file=0;file<input.locations.size();++file) {
        connection.context->InterruptCheck();
        auto *cached=prepared_file(input,file);
        NativeFilePreparation::File fresh;
        auto &facts=cached && !cached->types.empty()?*cached:fresh;
        if(facts.types.empty() || (!input.parquet_read_schema.empty() && facts.field_ids.empty())) {
            facts.names.clear();facts.types.clear();facts.field_ids.clear();
            const auto &path=input.locations[file];
            auto reader=bind.initial_reader && bind.initial_reader->GetFileName()==path?bind.initial_reader:
                bind.multi_file_reader->CreateReader(*connection.context,d::OpenFileInfo(path),*options,bind.file_options,*bind.interface);
            if (!input.parquet_read_schema.empty() && lemo_query_trace_enabled()) capture_log([&] {
                LogRecord record("worker", "parquet", "DEBUG", "managed_parquet_footer");
                record.field("path", path);
                emit_log(std::clog, std::move(record));
            });
            if(input.preparation)++input.preparation->schema_reads;
            for(const auto &column:reader->GetColumns()){
                facts.names.push_back(column.name);facts.types.push_back(column.type);
                if(!input.parquet_read_schema.empty()) {
                    if(column.identifier.IsNull() || column.identifier.type()!=d::LogicalType::INTEGER)throw std::invalid_argument("Parquet field ID missing");
                    facts.field_ids.push_back(column.GetIdentifierFieldId());
                }
            }
        }
        if(!input.parquet_read_schema.empty()) {
            std::set<int32_t> ids;
            for(auto id:facts.field_ids)if(id<=0 || !ids.insert(id).second)throw std::invalid_argument("invalid/duplicate Parquet field ID");
            for(const auto &field:input.parquet_read_schema) {
                const auto found=std::find(facts.field_ids.begin(),facts.field_ids.end(),static_cast<int32_t>(field.id));
                if(found==facts.field_ids.end()) {if(!field.nullable)throw std::invalid_argument("required Parquet field ID missing");continue;}
                const auto index=static_cast<size_t>(found-facts.field_ids.begin());
                if(!facts.types[index].EqualsIncludingCollation(decode_duckdb_type(field.type)))throw std::invalid_argument("Parquet field ID type mismatch");
            }
            if(cached && cached->types.empty())*cached=std::move(fresh);
            continue;
        }
        if(facts.types.size()!=definition.types.size())throw std::invalid_argument("native file physical schema width mismatch");
        for(size_t i=0;i<facts.types.size();++i) {
            const auto expected=storage?native_boundary_storage_type(definition.types[i]):definition.types[i];
            if(facts.names[i]!=d::Identifier(definition.names[i]) || !facts.types[i].EqualsIncludingCollation(expected))
                throw std::invalid_argument("native file physical schema mismatch");
        }
        if(cached && cached->types.empty()){cached->names=std::move(fresh.names);cached->types=std::move(fresh.types);}
    }
}
std::shared_ptr<NativeLogicalPlan> file_plan(d::Connection &connection,const NativeFragmentSource &definition,
        const NativeFileInput &input, d::unique_ptr<d::QueryNode> decoded_parquet = {}) {
    auto result=std::make_shared<NativeLogicalPlan>();
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        d::vector<d::unique_ptr<d::LogicalOperator>> parts;
        const bool ranged=std::any_of(input.ranges.begin(),input.ranges.end(),[](const auto &range){return bool(range);});
        if (decoded_parquet) {
            auto child = d::Binder::CreateBinder(*connection.context, binder.get());
            auto bound = child->Bind(*decoded_parquet);
            check_file_columns(definition, bound, false, false);
            parts.push_back(std::move(bound.plan));
        }
        if(!ranged && input.locations.size()>1 && input.native_catalogs.empty()) {
            auto query=parquet_collection_query(connection,input.locations,definition,input.parquet_read_schema);
            if(input.preparation)++input.preparation->binds;
            auto child=d::Binder::CreateBinder(*connection.context,binder.get());auto bound=child->Bind(*query);
            check_file_columns(definition,bound,false,false);
            check_collection_files(connection,definition,input,bound,false);
            result->root=std::move(bound.plan);
        }
        for(size_t file=0;(ranged || input.locations.size()==1 || !input.native_catalogs.empty()) && file<input.locations.size();++file) {
            const auto range=input.ranges.empty()?std::optional<ParquetReadRange>{}:input.ranges[file];
            if(range)for(auto name:definition.names) {
                for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
                if(name=="file_row_number")throw std::invalid_argument("native range ordinal name collision");
            }
            const auto native = input.native_catalogs.find(input.locations[file]);
            if (native != input.native_catalogs.end() && range)
                throw std::invalid_argument("native Shuffle input does not support Parquet ranges");
            d::unique_ptr<d::QueryNode> query;
            if (native == input.native_catalogs.end()) {
                query = parquet_query(connection, input.locations[file], bool(range), definition, input.parquet_read_schema);
            } else {
                auto select = d::make_uniq<d::SelectNode>();
                auto table = d::make_uniq<d::BaseTableRef>();
                table->SetQualifiedName(d::Identifier(native->second), d::Identifier("main"), d::Identifier("payload"));
                select->from_table = std::move(table);
                select->select_list.push_back(d::make_uniq<d::StarExpression>());
                query = std::move(select);
            }
            if(input.preparation)++input.preparation->binds;
            auto child=d::Binder::CreateBinder(*connection.context,binder.get());auto bound=child->Bind(*query);
            check_file_columns(definition,bound,bool(range),false);
            if(!input.parquet_read_schema.empty()) {
                auto single=input;single.locations={input.locations[file]};single.physical_files.clear();
                check_collection_files(connection,definition,single,bound,false);
            }
            bound.plan->ResolveOperatorTypes();
            if(range) {
                const auto bindings=bound.plan->GetColumnBindings();
                auto filter=d::make_uniq<d::LogicalFilter>();
                filter->expressions.push_back(d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                    d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.back()),
                    d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(range->begin))));
                filter->expressions.push_back(d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
                    d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.back()),
                    d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(range->end))));
                filter->children.push_back(std::move(bound.plan));
                d::vector<d::unique_ptr<d::Expression>> columns;
                for(size_t column=0;column<definition.types.size();++column)
                    columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(definition.types[column],bindings[column]));
                auto project=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(columns));
                project->children.push_back(std::move(filter));bound.plan=std::move(project);
            }
            parts.push_back(std::move(bound.plan));
        }
        if(!result->root) {
            if(parts.size()==1)result->root=std::move(parts.front());
            else result->root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),definition.types.size(),
                std::move(parts),d::LogicalOperatorType::LOGICAL_UNION,true);
        }
        if (!input.key_domains.empty()) bind_native_scan_keys(connection,*binder,result->root,definition,input.key_domains);
        result->root->ResolveOperatorTypes();result->types=result->root->types;
        for(const auto &name:definition.names)result->names.emplace_back(name);
    });
    return result;
}
std::map<std::string,std::string> read_boundary_metadata(d::Connection &connection,
    const std::vector<std::string> &paths, d::ClientContext &owner) {
    std::map<std::string,std::optional<std::string>> expected;
    d::vector<d::Value> files;
    for(const auto &path:paths)if(expected.emplace(path,std::nullopt).second)files.emplace_back(path);
    if(files.empty())return {};
    auto result=connection.TableFunction("parquet_kv_metadata",
        {d::Value::LIST(d::LogicalType::VARCHAR,std::move(files))})->Execute();
    if (result->HasError()) throw std::invalid_argument(result->GetError());
    while (auto chunk = result->Fetch()) {
        owner.InterruptCheck();
        if (!chunk->size()) break;
        if (chunk->ColumnCount() != 3) throw std::invalid_argument("invalid Parquet metadata layout");
        for (d::idx_t row = 0; row < chunk->size(); ++row) {
            const auto file=chunk->GetValue(0,row);
            if(file.IsNull())throw std::invalid_argument("invalid Parquet metadata file");
            const auto found=expected.find(d::StringValue::Get(file));
            if(found==expected.end())throw std::invalid_argument("unexpected Parquet metadata file");
            const auto key = chunk->GetValue(1, row);
            if (key.IsNull() || d::StringValue::Get(key) != native_boundary_metadata_key) continue;
            const auto value = chunk->GetValue(2, row);
            if (found->second || value.IsNull()) throw std::invalid_argument("duplicate/NULL native boundary metadata");
            found->second=d::StringValue::Get(value);
        }
    }
    if (result->HasError()) throw std::invalid_argument(result->GetError());
    std::map<std::string,std::string> metadata;
    for(auto &entry:expected) {
        if(!entry.second)throw std::invalid_argument("missing native boundary metadata");
        metadata.emplace(entry.first,std::move(*entry.second));
    }
    return metadata;
}
struct ParquetScanBinding {
    d::BoundTableFunction function;
    d::unique_ptr<d::FunctionData> data;
    d::vector<d::LogicalType> types;
};
struct ParquetScanLocal : d::LocalTableFunctionState {
    d::unique_ptr<d::LocalTableFunctionState> native;
    d::DataChunk wire;
    d::DataChunk decoded;
    std::unique_ptr<NativeBoundaryDecoder> decoder;
    std::vector<uint64_t> passthrough;
    d::vector<d::column_t> output_columns;
};
// Delegate only the native Parquet source callbacks. Filters/Union/range
// predicates stay in the caller's ordinary native logical pipeline.
struct FileScan : NativeInputScan {
    std::shared_ptr<ParquetScanBinding> binding;
    d::unique_ptr<d::FunctionData> data;
    std::vector<d::LogicalType> types;
    std::shared_ptr<const NativeBoundaryDecoder> decoder;
    FileScan(std::shared_ptr<ParquetScanBinding> value,std::vector<d::LogicalType> business,
             std::shared_ptr<const NativeBoundaryDecoder> verified)
        : binding(std::move(value)),data(binding->data->Copy()),types(std::move(business)),decoder(std::move(verified)) {}
    d::TableFunctionInitInput forward(d::TableFunctionInitInput &input) {
        return {data.get(),input.column_indexes,input.projection_ids,input.filters,input.sample_options,input.op};
    }
    d::unique_ptr<d::GlobalTableFunctionState> init_global(d::ClientContext &context,d::TableFunctionInitInput &input) override {
        auto native=forward(input);return binding->function.init_global(context,native);
    }
    d::unique_ptr<d::LocalTableFunctionState> init_local(d::ExecutionContext &context,d::TableFunctionInitInput &input,
            d::GlobalTableFunctionState *global) override {
        auto native=forward(input);auto local=d::make_uniq<ParquetScanLocal>();
        local->native=binding->function.init_local(context,native,global);
        std::vector<uint64_t> columns;
        d::vector<d::LogicalType> wire;
        // Parquet can retain the full scan order when no column is removed,
        // even if the caller's final projection is a permutation of that order.
        auto projected = global->Cast<d::MultiFileGlobalState>().projection_ids;
        if (projected.empty()) for (size_t i=0;i<input.column_ids.size();++i) projected.push_back(i);
        auto requested = input.projection_ids;
        if (requested.empty()) for (size_t i=0;i<input.column_ids.size();++i) requested.push_back(i);
        for (auto ordinal : requested) {
            const auto found=std::find(projected.begin(),projected.end(),ordinal);
            if (found==projected.end()) throw std::invalid_argument("native file scan removed a requested column");
            local->output_columns.push_back(static_cast<d::column_t>(found-projected.begin()));
        }
        for (auto ordinal : projected) {
            if (ordinal>=input.column_ids.size()) throw std::invalid_argument("native file scan projection outside input");
            const auto column=input.column_ids[ordinal];
            const bool extra=column!=d::COLUMN_IDENTIFIER_ROW_ID && column>=types.size();
            columns.push_back(extra?d::COLUMN_IDENTIFIER_ROW_ID:column);
            local->passthrough.push_back(extra);
            wire.push_back(column==d::COLUMN_IDENTIFIER_ROW_ID?d::LogicalType::BIGINT:binding->types.at(column));
        }
        local->decoder=std::make_unique<NativeBoundaryDecoder>(decoder->project(columns));
        local->wire.Initialize(d::Allocator::Get(context.client),wire);
        return std::move(local);
    }
    void scan(d::ClientContext &context,d::TableFunctionInput &input,d::DataChunk &output) override {
        auto &local=input.local_state->Cast<ParquetScanLocal>();
        local.wire.Reset();
        d::TableFunctionInput native(data.get(),local.native.get(),input.global_state);
        native.results_execution_mode=input.results_execution_mode;native.interrupt_state=input.interrupt_state;
        binding->function.function(context,native,local.wire);input.async_result=std::move(native.async_result);
        if(!local.wire.size())return;
        local.decoder->decode_into(local.wire,local.decoded);
        for(size_t i=0;i<local.passthrough.size();++i)if(local.passthrough[i])local.decoded.data[i].Reference(local.wire.data[i]);
        output.ReferenceColumns(local.decoded,local.output_columns);
    }
};
d::unique_ptr<d::QueryNode> private_file_query(d::Connection &connection,const NativeFragmentSource &definition,
        const NativeFileInput &input) {
    auto runtime=definition;runtime.port=input.native_port?input.native_port:1024+input.port;
    const bool ranged=std::any_of(input.ranges.begin(),input.ranges.end(),[](const auto &r){return bool(r);});
    if(ranged) {
        for(auto name : runtime.names) {
            for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            if(name=="file_row_number")throw std::invalid_argument("native range ordinal name collision");
        }
        runtime.names.push_back("file_row_number");runtime.types.push_back(d::LogicalType::BIGINT);
    }
    std::vector<uint64_t> columns;for(size_t i=0;i<definition.types.size();++i)columns.push_back(i);
    std::shared_ptr<const NativeBoundaryDecoder> verified;
    const bool shareable=input.preparation && std::any_of(input.physical_files.begin(),input.physical_files.end(),[](const auto &id){return bool(id);});
    const bool distinct_paths=std::set<std::string>(input.locations.begin(),input.locations.end()).size()==input.locations.size();
    const auto read_metadata=[&](const std::vector<std::string> &paths) {
        if(input.preparation){input.preparation->metadata_reads+=paths.size();++input.preparation->metadata_queries;}
        return read_boundary_metadata(connection,paths,*connection.context);
    };
    std::map<std::string,std::string> fetched;
    if(distinct_paths) {
        std::vector<std::string> missing;
        std::set<const NativeFilePreparation::File *> pending_physical;
        for(size_t file=0;file<input.locations.size();++file) {
            const auto *cached=shareable?prepared_file(input,file):nullptr;
            if(cached && (cached->metadata || !pending_physical.insert(cached).second))continue;
            missing.push_back(input.locations[file]);
        }
        if(!missing.empty())fetched=read_metadata(missing);
    }
    if(!shareable) {
        std::vector<std::string> metadata;
        for(const auto &path:input.locations)metadata.push_back(distinct_paths?fetched.at(path):read_metadata({path}).at(path));
        verified=std::make_shared<const NativeBoundaryDecoder>(definition.types,columns,metadata);
    } else for(size_t file=0;file<input.locations.size();++file) {
        connection.context->InterruptCheck();
        auto *cached=prepared_file(input,file);
        const auto metadata=cached && cached->metadata?*cached->metadata:
            distinct_paths?fetched.at(input.locations[file]):read_metadata({input.locations[file]}).at(input.locations[file]);
        bool matching=cached && cached->decoder && cached->decoder_types.size()==definition.types.size();
        if(matching)for(size_t i=0;i<definition.types.size();++i)
            matching=matching && cached->decoder_types[i].EqualsIncludingCollation(definition.types[i]);
        auto decoder=matching?cached->decoder:std::make_shared<const NativeBoundaryDecoder>(definition.types,columns,std::vector<std::string>{metadata});
        if(cached){cached->metadata=metadata;cached->decoder=decoder;cached->decoder_types=definition.types;}
        if(!verified)verified=std::move(decoder);
    }
    std::vector<std::shared_ptr<ParquetScanBinding>> scans;
    const size_t count=ranged?input.locations.size():1;
    for(size_t part=0;part<count;++part) {
        auto query=ranged?parquet_query(connection,input.locations[part],true,definition,input.parquet_read_schema):parquet_collection_query(connection,input.locations,definition,input.parquet_read_schema);
        auto scan=std::make_shared<ParquetScanBinding>();
        connection.context->RunFunctionInTransaction([&] {
            if(input.preparation)++input.preparation->binds;
            auto binder=d::Binder::CreateBinder(*connection.context);auto bound=binder->Bind(*query);
            check_file_columns(definition,bound,ranged,true);
            if(!ranged)check_collection_files(connection,definition,input,bound,true);
            auto *op=bound.plan.get();
            while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children.front().get();
            if(op->type!=d::LogicalOperatorType::LOGICAL_GET)throw std::invalid_argument("native Parquet source binding shape");
            auto &get=op->Cast<d::LogicalGet>();scan->function=get.function;
            scan->data=get.bind_data->Copy();
            scan->types=get.returned_types;
        });
        scans.push_back(std::move(scan));
    }
    register_native_fragment_input(connection,runtime,[scans,verified,types=definition.types](d::ClientContext &,uint64_t slice) {
        if(slice>=scans.size())throw std::invalid_argument("native file slice outside binding");
        // Native FunctionData::Copy makes independent scan state without a
        // second bind. All files/types/identities were checked before projection.
        return std::make_shared<FileScan>(scans[slice],types,verified);
    });
    std::vector<d::unique_ptr<d::QueryNode>> parts;
    for(size_t part=0;part<count;++part) {
        auto select=d::make_uniq<d::SelectNode>();auto table=d::make_uniq<d::TableFunctionRef>();
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
        arguments.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(part)));
        table->function=d::make_uniq<d::FunctionExpression>(d::Identifier(native_source_function(runtime.port)),std::move(arguments));
        select->from_table=std::move(table);
        for(const auto &name : definition.names)select->select_list.push_back(d::make_uniq<d::ColumnRefExpression>(d::Identifier(name)));
        if(ranged && input.ranges[part]) {
            const auto &range=*input.ranges[part];
            auto lower=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                d::make_uniq<d::ColumnRefExpression>(d::Identifier("file_row_number")),d::ConstantExpression::FromValue(d::Value::BIGINT(range.begin)));
            auto upper=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_LESSTHAN,
                d::make_uniq<d::ColumnRefExpression>(d::Identifier("file_row_number")),d::ConstantExpression::FromValue(d::Value::BIGINT(range.end)));
            select->where_clause=d::make_uniq<d::ConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,std::move(lower),std::move(upper));
        }
        parts.push_back(std::move(select));
    }
    while(parts.size()>1) {
        auto count=parts.size();
        for(size_t part=0;part<count;part+=2) {
            if(part+1==count){parts[part/2]=std::move(parts[part]);continue;}
            auto combined=d::make_uniq<d::SetOperationNode>();combined->setop_type=d::SetOperationType::UNION;
            combined->setop_all=true;combined->children.push_back(std::move(parts[part]));combined->children.push_back(std::move(parts[part+1]));parts[part/2]=std::move(combined);
        }
        parts.resize((count+1)/2);
    }
    return std::move(parts.front());
}
std::shared_ptr<NativeLogicalPlan> mixed_private_file_plan(d::Connection &connection,
    const NativeFragmentSource &definition, const NativeFileInput &input) {
    auto native = input;
    auto parquet = input;
    native.locations.clear();
    native.ranges.clear();
    native.physical_files.clear();
    parquet.locations.clear();
    parquet.ranges.clear();
    parquet.physical_files.clear();
    parquet.native_catalogs.clear();
    for (size_t i = 0; i < input.locations.size(); ++i) {
        auto &target = input.native_catalogs.count(input.locations[i]) ? native : parquet;
        target.locations.push_back(input.locations[i]);
        if (!input.ranges.empty()) target.ranges.push_back(input.ranges[i]);
        if (!input.physical_files.empty()) target.physical_files.push_back(input.physical_files[i]);
    }
    auto decoded = parquet.locations.empty() ? nullptr : private_file_query(connection, definition, parquet);
    return file_plan(connection, definition, native, std::move(decoded));
}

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
    const RegionPlans &internal, bool metadata, std::map<d::TableIndex,uint32_t> *shared_references) {
    validate_native_task_fragment(fragment);
    if (is_native_tail(fragment)) {
        const auto program = decode_native_tail(fragment);
        return native_tail_plan(connection, restore_task_node(connection, program.input, inputs, internal,
            metadata, shared_references), program.limit);
    }
    if (is_native_region(fragment)) return restore_execution_region(connection, fragment, inputs, metadata);
    std::vector<NativeFragmentInput> bindings;
    for (auto definition : task_sources(connection,fragment)) {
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
            if (input->native_catalogs.empty()) binding.query = private_file_query(connection, definition, *input);
            else binding.logical = mixed_private_file_plan(connection, definition, *input);
        } else binding.logical = file_plan(connection, definition, *input);
        bindings.push_back(std::move(binding));
    }
    if (!metadata && bindings.size() != inputs.size() + internal.size()) throw std::invalid_argument("unused native file input");
    auto root = restore_native_fragment(connection, native_fragment(connection,fragment), bindings, shared_references);
    // Region composition still needs copyable native logical operators. Lower
    // selected Joins once, after all CTE owners and consumers are assembled.
    if (!shared_references && fragment.format_version==22) {
        if (!metadata) prepare_native_scan_filters(connection);
        lower_map_joins(root);
    }
    return root;
}
} // namespace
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
d::unique_ptr<d::LogicalOperator> restore_native_task(d::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const NativeTaskOutputFactory &outputs, std::shared_ptr<const TaskComputationBase> computation,
    std::optional<uint32_t> collection_partition, std::optional<uint32_t> range_partition,
    std::optional<uint32_t> input_partition, std::optional<NativeRegionRecipeSelection> region_recipe) {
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
        input->root=restore_native_task(connection,child,inputs, {}, checked,
            child.collection_partitions?input_partition:std::optional<uint32_t>{},
            child.range_input?input_partition:std::optional<uint32_t>{});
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
    if (is_native_region(fragment)) return restore_execution_region(connection,fragment,inputs,false,outputs,
        computation?computation->region().get():nullptr,region_recipe);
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
} // namespace lemo
