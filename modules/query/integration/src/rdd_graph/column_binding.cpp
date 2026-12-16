#include "column_binding.hpp"
#include "column_facts.hpp"
#include "../native_rdd_execution_internal.hpp"
#include "lemo/native_planning/state.hpp"
namespace lemo::native_rdd_execution_detail {
bool supports_direct_order_type(const duckdb::LogicalType &type) {
    return !native_value_codec_type(type) || (!type.HasAlias() &&
        (type.id()==duckdb::LogicalTypeId::HUGEINT || type.id()==duckdb::LogicalTypeId::UHUGEINT));
}

uint32_t sort_key_ordinal(const NativeSortBinding &certificate,const c::SortOrder::Ordering &orders,size_t index,
        const e::SparkPlan::Attributes &input) {
    require(orders.size()==certificate.input_ordinals().size(),"native Sort certificate key dimensions differ");
    const auto order=orders.at(index);
    const auto ordinal=certificate.input_ordinals().at(index);
    const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
    // BindReferences matches ExprId. Qualifier and a conservative reference
    // nullable do not replace the certificate's full actual-input proof.
    require(ordinal && *ordinal<input.size() && reference && reference->expr_id()==input[*ordinal]->expr_id() &&
        order->native_binding() && order->binding_matches_input(),
        "native Sort EP requires certificate-bound AttributeReference order keys");
    const auto &binding=*order->native_binding();
    const auto &type=binding.input_type;
    require(binding.input_type.EqualsIncludingCollation(input[*ordinal]->data_type()) &&
        binding.prepared_type.EqualsIncludingCollation(type) &&
        supports_direct_order_type(type),
        "native Sort key preparation/storage family is outside the qualified direct scalar domain");
    return *ordinal;
}

bool matching_reference(const c::Attribute &reference,const c::Attribute &actual) {
    return (!actual.nullable() || reference.nullable()) &&
        reference.with_qualifier({})->with_nullability(actual.nullable())->fast_equals(*actual.with_qualifier({}));
}

p::PhysicalColumn ColumnSemantics::describe_column(const c::AttributePtr &attribute) const {
    const auto &hash_columns = facts_.hash_columns;
    const auto &order_columns = facts_.order_columns;
    const auto &state_columns = facts_.state_columns;
    p::ComparisonSemantics comparison;
    if(const auto key=hash_columns.find(attribute->expr_id());key!=hash_columns.end()) {
        auto actual=key->second;actual.key_types={attribute->data_type()};
        actual.comparisons={native_physical::comparison(attribute->data_type())};
        require(p::same_hash_contract(key->second,actual),"native Hash key ExprId type/comparison differs across regions");
        comparison=key->second.comparisons.front();
    }
    if(const auto order=order_columns.find(attribute->expr_id());order!=order_columns.end()) {
        require(order->second.type.EqualsIncludingCollation(attribute->data_type()),"native Sort order type drifted across computations");
        comparison=order->second.comparison;
    }
    if(attribute->data_type().IsAggregateState()) {
        const auto state=state_columns.find(attribute->expr_id());
        require(state!=state_columns.end() && state->second->state_type().EqualsIncludingCollation(attribute->data_type()),
            "native aggregate column has no authenticated state binding");
        return p::PhysicalColumn{p::ValueId(0),attribute->name(),state->second->carrier_type(),attribute->nullable(),
            p::ValueRole::AggregateState,native_physical::comparison(attribute->data_type())};
    }
    if (!comparison.decoded_type && facts_.wide_union_values.count(attribute->expr_id())) {
        require(attribute->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT),
            "native Union wide value changed its exact type");
        comparison=native_physical::comparison(attribute->data_type());
    }
    if(comparison.decoded_type) {
        return p::PhysicalColumn{p::ValueId(0),attribute->name(),native_boundary_storage_type(attribute->data_type()),
            attribute->nullable(),p::ValueRole::NativeValue,std::move(comparison)};
    }
    return p::PhysicalColumn{p::ValueId(0),attribute->name(),attribute->data_type(),attribute->nullable(),
        p::ValueRole::Business,std::move(comparison)};
}

InputReferences passthrough_references(const e::SparkPlan::Attributes &attributes,const ColumnScope &inputs) {
    InputReferences references;
    for(const auto &attribute:attributes) {
        require(inputs.count(attribute->expr_id()),"native pass-through field has no actual producer occurrence");
        references.emplace_back(inputs.at(attribute->expr_id()));
    }
    return references;
}

InputReferences projected_references(const std::vector<c::NamedExpressionPtr> &projects,
        const e::SparkPlan::Attributes &input,const InputReferences &references) {
    require(input.size()==references.size(),"native projection input provenance width differs");
    const c::AttributeSeq attributes(input);InputReferences output;
    for(const auto &project:projects) {
        c::Expression::Ptr expression=project;
        while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
        // A copied Alias may keep its id while replacing the child. Such
        // same-input-scope shadowing can also invalidate PP ordering/hash
        // metadata; do not certify it by the coincident output id.
        require(attributes.index_of(project->expr_id())<0 || (reference && reference->expr_id()==project->expr_id()),
            "native Project output ExprId shadows another actual input expression");
        if(!reference) { output.push_back({});continue; }
        const auto ordinal=attributes.index_of(reference->expr_id());
        require(ordinal>=0 && matching_reference(*reference->with_name(input[size_t(ordinal)]->name()),*input[size_t(ordinal)]),
            "native Project reference differs from its actual child occurrence");
        output.push_back(references[size_t(ordinal)]);
    }
    return output;
}

bool ColumnSemantics::inherit(p::PhysicalColumn &column,const p::PhysicalColumn *inherited,
        bool preserve_group_keys) const {
    if(inherited && inherited->type.EqualsIncludingCollation(column.type) && inherited->nullable==column.nullable &&
        inherited->role==column.role && same_comparison(inherited->comparison,column.comparison)) { column=*inherited; return true; }
    else if (preserve_group_keys && inherited && !inherited->nullable && column.nullable &&
            inherited->type.EqualsIncludingCollation(column.type) && inherited->role == column.role &&
            same_comparison(inherited->comparison, column.comparison)) {
        // Key-only grouping retains the input value, even when its public output is nullable.
        column.value = inherited->value;
        return true;
    }
    return false;
}
} // namespace lemo::native_rdd_execution_detail
