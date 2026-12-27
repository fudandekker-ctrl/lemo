#include "fragment_internal.hpp"
#include "task_internal.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include "lemo/native_planning/row_domain_binding.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include "builtin_identity.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/logical_operator_deep_copy.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/operator/logical_sample.hpp>
#include <duckdb/planner/operator/logical_delim_get.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include "lemo/native_planning/detail/window_limit.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/window_range_info.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/planner.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
namespace native_fragment_detail {
namespace {
struct BoundInput {
    std::shared_ptr<NativeLogicalPlan> plan;
    size_t remaining = 0;
};
using BoundInputs = std::map<uint32_t, BoundInput>;

void count_input_uses(d::LogicalOperator &op, BoundInputs &owned) {
    if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        if (get.function.bind == bind_source && get.bind_data) {
            auto entry = owned.find(get.bind_data->Cast<SourceData>().source.port);
            if (entry != owned.end()) ++entry->second.remaining;
        }
    }
    for (auto &child : op.children) count_input_uses(*child, owned);
}

// DuckDB v2.0.0 LogicalOperatorDeepCopy visits index owners in postorder.
// Collect without mutation so an unsupported owner or ambiguous unused
// aggregate index can still take the normal deep-copy path.
bool collect_indexes(d::LogicalOperator &op, std::vector<d::TableIndex *> &fields) {
    for (auto &child : op.children) {
        if (!collect_indexes(*child, fields)) return false;
    }
    using Type = d::LogicalOperatorType;
    switch (op.type) {
    case Type::LOGICAL_GET:
        fields.push_back(&op.Cast<d::LogicalGet>().table_index);
        return true;
    case Type::LOGICAL_PROJECTION:
        fields.push_back(&op.Cast<d::LogicalProjection>().table_index);
        return true;
    case Type::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        auto &aggregate = op.Cast<d::LogicalAggregate>();
        fields.push_back(&aggregate.group_index);
        fields.push_back(&aggregate.aggregate_index);
        // LogicalAggregate::GetTableIndex omits an absent GROUPING slot.
        if (aggregate.groupings_index.IsValid() || !aggregate.grouping_functions.empty())
            fields.push_back(&aggregate.groupings_index);
        return true;
    }
    case Type::LOGICAL_COMPARISON_JOIN: {
        auto &join = op.Cast<d::LogicalComparisonJoin>();
        if (join.join_type == d::JoinType::MARK) fields.push_back(&join.mark_index);
        return true;
    }
    case Type::LOGICAL_FILTER:
    case Type::LOGICAL_ORDER_BY:
        return true;
    default:
        return false;
    }
}

// Only fresh operators belong to this local binder. Producers have already
// been assigned region indexes and must never be visited by this replacer.
bool prepare_region_inputs(d::ClientContext &context, d::LogicalOperator &root,
    const std::map<uint32_t, const NativeFragmentInput *> &inputs, BoundInputs &bound,
    native_task_detail::RegionIndexes &region) {
    auto owned = bound;
    for (const auto &[port, input] : inputs) {
        if (owned.count(port)) continue;
        if (!input->logical || !input->logical->root || !input->logical->shared_references.empty()) return false;
        owned.emplace(port, BoundInput{input->logical});
    }
    count_input_uses(root, owned);
    for (const auto &entry : owned) {
        if (entry.second.remaining != 1) return false;
    }
    std::vector<d::TableIndex *> fields;
    if (!collect_indexes(root, fields)) return false;
    for (const auto &entry : bound) {
        if (!collect_indexes(*entry.second.plan->root, fields)) return false;
    }
    if (!region.allocator) region.allocator = d::Binder::CreateBinder(context);
    d::unordered_map<d::TableIndex, d::TableIndex> mapping;
    for (const auto *field : fields) {
        if (!field->IsValid() || !mapping.emplace(*field, region.allocator->GenerateTableIndex()).second)
            return false;
    }
    for (const auto &[port, input] : inputs) {
        if (input->logical && !input->logical->binding_environment.empty())
            adopt_native_binding_environment(context, input->logical->binding_environment);
    }
    for (auto *field : fields) *field = mapping.at(*field);
    d::TableBindingReplacer replacer(mapping, nullptr);
    replacer.VisitOperator(root);
    for (const auto &entry : bound) replacer.VisitOperator(*entry.second.plan->root);
    bound.swap(owned);
    return true;
}

void replace_sources(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,
    const std::map<uint32_t, const NativeFragmentInput *> &inputs, std::set<uint32_t> &used,
    d::ColumnBindingReplacer &replacer, std::map<d::TableIndex,uint32_t> *shared_references,
    BoundInputs &owned) {
    if (op->type != d::LogicalOperatorType::LOGICAL_GET) {
        for (auto &child : op->children) replace_sources(child, binder, inputs, used, replacer, shared_references, owned);
        return;
    }
    auto &get = op->Cast<d::LogicalGet>();
    if(validate_if_integer_series(get)){for(auto &child:op->children)replace_sources(child,binder,inputs,used,replacer,shared_references,owned);return;}
    require(get.function.bind==bind_source && get.bind_data,"native replacement requires source proxy");
    const auto &source = get.bind_data->Cast<SourceData>().source;
    const auto found = inputs.find(source.port);
    require(found != inputs.end(), "missing native fragment input");
    const auto &input = *found->second;
    check_source(input.source, source);
    auto entry = owned.find(source.port);
    auto *logical = entry == owned.end() ? input.logical.get() : entry->second.plan.get();
    require(bool(input.query) != bool(logical), "native input requires one query or owned plan");
    d::BoundStatement bound;
    // A region input is moved only after proving a single occurrence. Fresh
    // local file plans can also be copied until their last occurrence.
    if (entry != owned.end() && --entry->second.remaining == 0) {
        bound.plan = std::move(logical->root);
        bound.types = std::move(logical->types);
        bound.names = std::move(logical->names);
    } else if (logical) {
        auto child_binder = d::Binder::CreateBinder(binder.context, &binder);
        auto copied = copy_native_logical_plan(*child_binder, *logical);
        require(shared_references || copied.shared_references.empty(), "shared input outside execution region");
        if (shared_references) shared_references->insert(copied.shared_references.begin(), copied.shared_references.end());
        bound.plan = std::move(copied.root);
        bound.types = logical->types;
        bound.names = logical->names;
    } else {
        auto child_binder = d::Binder::CreateBinder(binder.context, &binder);
        auto query = input.query->Copy();
        bound = child_binder->Bind(*query);
    }
    require(same_types(std::vector<d::LogicalType>(bound.types.begin(), bound.types.end()), source.types),
        "native fragment input type mismatch");
    require(bound.names.size() == source.names.size(), "native fragment input field mapping mismatch");
    for (size_t i = 0; i < source.names.size(); ++i)
        require(bound.names[i].GetIdentifierName() == source.names[i], "native fragment input field mapping mismatch");
    bound.plan->ResolveOperatorTypes();
    const auto actual_bindings = bound.plan->GetColumnBindings();
    const auto old_bindings = get.GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (const auto &binding : old_bindings) {
        const auto &column = get.GetColumnIds().at(binding.column_index.GetIndexUnsafe());
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),
            "unsupported native source column");
        const auto index = column.GetPrimaryIndex();
        require(index < actual_bindings.size(), "native fragment input column mismatch");
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(source.types[index], actual_bindings[index]));
    }
    auto projection = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
    projection->children.push_back(std::move(bound.plan));
    projection->ResolveOperatorTypes();
    if (!same_types(std::vector<d::LogicalType>(projection->types.begin(), projection->types.end()),
        std::vector<d::LogicalType>(get.types.begin(), get.types.end()))) {
        std::ostringstream detail;
        detail << "native fragment projected schema mismatch: port=" << source.port
               << " expected_width=" << get.types.size() << " actual_width=" << projection->types.size()
               << " bindings=" << old_bindings.size() << " columns=" << get.GetColumnIds().size()
               << " projections=" << get.projection_ids.size();
        const auto width=std::min<size_t>(8,std::max(get.types.size(),projection->types.size()));
        for (size_t i=0;i<width;++i) {
            detail << " [slot=" << i;
            if(i<old_bindings.size()) {
                const auto scan=old_bindings[i].column_index.GetIndexUnsafe();
                detail << " scan=" << scan << " source=" << get.GetColumnIds().at(scan).GetPrimaryIndex();
            }
            detail << " expected=" << (i<get.types.size()?get.types[i].ToString():"<missing>")
                   << " actual=" << (i<projection->types.size()?projection->types[i].ToString():"<missing>") << ']';
        }
        throw std::invalid_argument(detail.str().substr(0,4096));
    }
    replacer.AddReplacements(old_bindings, projection->GetColumnBindings());
    used.insert(source.port);
    op = std::move(projection);
}
} // namespace

void rebind_owned_sources(d::Connection &connection, d::unique_ptr<d::LogicalOperator> &root,
    const std::map<uint32_t, const NativeFragmentInput *> &by_port, const std::vector<d::LogicalType> &types,
    std::map<d::TableIndex,uint32_t> *shared_references, const native_task_detail::RestoreInputs *inputs) {
    auto binder = d::Binder::CreateBinder(*connection.context);
    d::LogicalPlanStatement statement(std::move(root));
    auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
    root = std::move(bound.plan);
    d::ColumnBindingReplacer replacer;
    std::set<uint32_t> used;
    BoundInputs owned;
    auto *region = inputs ? inputs->indexes : nullptr;
    if (inputs) {
        for (const auto &[port, file] : inputs->files) {
            const auto &input = *by_port.at(port);
            require(file && file->port == port && !input.logical && !input.query, "invalid native file input");
            if (region && !file->native_catalogs.empty()) region->enabled = false;
            owned[port].plan = native_task_detail::bind_file_plan(connection, *binder, input.source, *file, {});
        }
    }
    if (region && region->enabled)
        region->enabled = prepare_region_inputs(*connection.context, *root, by_port, owned, *region);
    if (region && region->enabled) {
        // Every source is owned. Only projection indexes are allocated here.
        replace_sources(root, *region->allocator, by_port, used, replacer, shared_references, owned);
    } else {
        if (!owned.empty()) count_input_uses(*root, owned);
        replace_sources(root, *binder, by_port, used, replacer, shared_references, owned);
    }
    require(used.size() == by_port.size(), "unused native fragment input");
    replacer.VisitOperator(*root);
    root->ResolveOperatorTypes();
    d::Planner::VerifyPlan(*connection.context, root);
    require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), types),
        "native fragment rebuilt result type mismatch");
    if (region && !region->enabled && region->sole_intermediate) {
        // The fallback just assembled the whole surviving tree in this
        // binder's index space. LogicalPlanStatement seeded it above and
        // child binders share its counter. Resume only on the next node,
        // which must still pass prepare_region_inputs independently.
        region->allocator = std::move(binder);
        region->enabled = true;
    }
}
}

NativeLogicalPlan copy_native_logical_plan(d::Binder &binder, NativeLogicalPlan &source) {
    NativeLogicalPlan result;
    if(!source.binding_environment.empty())adopt_native_binding_environment(binder.context,source.binding_environment);
    result.binding_environment=source.binding_environment;
    // An unused aggregate index can legally overlap an imported child's active
    // index. The pinned deep copier maps all three aggregate indices, including
    // unused ones, and would overwrite that child's replacement. Give only
    // conflicting unused slots fresh identities in a private copy first.
    std::set<d::TableIndex> active;
    d::idx_t next_index=0;
    const auto remember=[&](d::TableIndex index) {
        if(!index.IsValid())return;
        require(index.index<std::numeric_limits<d::idx_t>::max()-1,"native copy table index exhausted");
        next_index=std::max(next_index,index.index+1);
    };
    const auto collect=[&](const auto &self,d::LogicalOperator &op)->void {
        for(const auto index:op.GetTableIndex())remember(index);
        for(const auto &binding:op.GetColumnBindings()) {remember(binding.table_index);active.insert(binding.table_index);}
        for(auto &child:op.children)self(self,*child);
    };collect(collect,*source.root);
    const auto unused=[&](d::LogicalOperator &op,const auto &visit) {
        if(op.type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)return;
        auto &aggregate=op.Cast<d::LogicalAggregate>();
        if(aggregate.groups.empty())visit(aggregate.group_index);
        if(aggregate.expressions.empty())visit(aggregate.aggregate_index);
        if(aggregate.grouping_functions.empty())visit(aggregate.groupings_index);
    };
    bool conflict=false;
    const auto detect=[&](const auto &self,d::LogicalOperator &op)->void {
        unused(op,[&](d::TableIndex &index){conflict|=index.IsValid() && active.count(index);});
        for(auto &child:op.children)self(self,*child);
    };detect(detect,*source.root);
    d::unique_ptr<d::LogicalOperator> normalized;
    if(conflict) {
        normalized=source.root->Copy(binder.context);
        const auto normalize=[&](const auto &self,d::LogicalOperator &op)->void {
            unused(op,[&](d::TableIndex &index){if(index.IsValid() && active.count(index)) {
                require(next_index<std::numeric_limits<d::idx_t>::max(),"native copy table index exhausted");
                index=d::TableIndex(next_index++);
            }});
            for(auto &child:op.children)self(self,*child);
        };normalize(normalize,*normalized);
    }
    d::LogicalOperatorDeepCopy copy(binder, nullptr);
    result.root = copy.DeepCopy(conflict?normalized:source.root);
    result.names = source.names; result.types = source.types;
    if (source.shared_references.empty()) return result;
    // DeepCopy remaps relation indexes and may restore projection maps with
    // projections. Native CTERef occurrences retain traversal order.
    const auto references = [](d::LogicalOperator &root) {
        std::vector<d::LogicalCTERef *> refs;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_CTE_REF) refs.push_back(&op.Cast<d::LogicalCTERef>());
            for (auto &child : op.children) self(self,*child);
        };
        visit(visit,root); return refs;
    };
    const auto before = references(*source.root), after = references(*result.root);
    require(before.size() == after.size(), "native shared copy changed reference count");
    for (size_t i = 0; i < before.size(); ++i) {
        const auto found = source.shared_references.find(before[i]->table_index);
        if (found != source.shared_references.end())
            result.shared_references.emplace(after[i]->table_index, found->second);
    }
    require(result.shared_references.size() == source.shared_references.size(), "native shared copy lost reference");
    return result;
}

NativeRowDomainBinding::NativeRowDomainBinding(d::LogicalOperator &root,bool zero)
    : root_(&root),bindings_(root.GetColumnBindings()),types_(root.types),zero_(zero) {}

void NativeRowDomainBinding::validate(d::LogicalOperator &root) const {
    require(&root==root_ && root.GetColumnBindings()==bindings_ && root.types.size()==types_.size(),
        "native row-domain proof belongs to another root/layout");
    for(size_t i=0;i<types_.size();++i)
        require(root.types[i].EqualsIncludingCollation(types_[i]),"native row-domain proof type changed");
    require(!types_.empty(),"native row-domain proof has no private output");
    if(zero_)require(types_.size()==1 && types_[0]==d::LogicalType::BIGINT,
        "native zero-tuple carrier is not its canonical BIGINT slot");
}

NativeRowDomainBinding retain_native_row_domains(d::unique_ptr<d::LogicalOperator> &root,d::Binder &binder) {
    require(bool(root),"native row-domain proof requires its actual root");
    root->ResolveOperatorTypes();const bool zero=root->GetColumnBindings().empty();
    detail::RowWitnesses witnesses;detail::retain_row_domains(root,binder,witnesses);
    if(zero)require(root->GetColumnBindings().size()==1 && witnesses.count(root->GetColumnBindings()[0]),
        "native zero-tuple root has no actual retained row witness");
    NativeRowDomainBinding binding(*root,zero);binding.validate(*root);return binding;
}


} // namespace lemo
