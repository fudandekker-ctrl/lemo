#include "column_facts.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/plan/physical_nodes.hpp"
#include "column_binding.hpp"
#include "region_analysis.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
namespace lemo::native_rdd_execution_detail {
void collect_column_facts(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const std::vector<Region> &lineage, ColumnFacts &facts, bool private_wide_integer_result) {
    // Only actual qualified Hash keys acquire native comparison metadata.
    // Keeping non-key columns unchanged preserves the existing narrow/Gather
    // domain: comparison(HUGEINT) carries decoded_type, whose physical owner
    // is a private NativeValue role rather than this adapter's Business column.
    auto &hash_columns = facts.hash_columns;
    const auto record_hash_column = [&](const c::AttributePtr &attribute) {
        const auto contract = native_physical::NativeHashContract({attribute->data_type()}).physical_contract();
        const auto fact = hash_columns.emplace(attribute->expr_id(), contract);
        require(fact.second || p::same_hash_contract(fact.first->second, contract),
            "native Hash key ExprId has conflicting native comparison facts");
    };
    const auto record_hash_binding = [&](NativeHashShuffleBinding::Ptr certificate) {
        if (!certificate) return;
        const auto &binding = *certificate;
        const auto &ids = binding.key_expr_ids();
        const auto &contract = binding.hash().physical_contract();
        require(ids.size() == binding.input_ordinals().size() && ids.size() == contract.key_types.size() &&
            ids.size() == contract.comparisons.size(), "native Hash binding signature width differs");
        for (size_t i = 0; i < ids.size(); ++i) {
            auto fact = contract;
            fact.key_types = {contract.key_types[i]}; fact.comparisons = {contract.comparisons[i]};
            const auto found = hash_columns.emplace(ids[i],fact);
            require(found.second || p::same_hash_contract(found.first->second,fact),
                "native Hash key ExprId has conflicting native comparison facts");
        }
    };
    const auto record_hash = [&](const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle) {
        if(shuffle)record_hash_binding(shuffle->hash_binding());
    };
    for (const auto &region:lineage) {
        record_hash(e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(region.boundary));
        if(const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary))
            record_hash(candidate->hash_reader());
        if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary))
            record_hash_binding(window->window_binding()->hash_binding());
        if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
            const auto &phase=*aggregate->phase_binding();
            const auto reader=phase.phase()==c::AggregateMode::Final?aggregate_shuffle_reader(aggregate):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
            if(reader)record_hash(reader);
            // A grouped aggregate can inherit a route from its actual parent,
            // including through a Window projection with new output ExprIds.
            // Collect facts for that route even without a new aggregate Shuffle.
            if (phase.phase() == c::AggregateMode::Complete || phase.phase() == c::AggregateMode::Final ||
                phase.inherits_group_hash()) {
                if (const auto route = phase.group_hash_partitioning()) {
                    const auto attributes = phase.input_layout()->business_attributes();
                    const c::AttributeSeq scope(attributes);
                    for (const auto &expression : route->expressions()) {
                        const auto key = e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
                        const auto ordinal = key ? scope.index_of(key->expr_id()) : -1;
                        require(key && ordinal >= 0 && same_key_reference(*key, *attributes.at(size_t(ordinal))),
                            "aggregate actual route differs from its frozen input occurrence");
                        record_hash_column(attributes.at(size_t(ordinal)));
                    }
                }
            }
            if (phase.phase() == c::AggregateMode::Complete || phase.local_partial_producer() ||
                (reader && !reader->hash_binding()))
                for (const auto &group : phase.request().grouping_expressions)
                    record_hash_column(group->to_attribute());
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary))
            if(!join->single_input_domain())for(bool side:{false,true})record_hash_binding(join->input_hash_binding(side));
        if(const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(region.boundary); join && !join->is_nested_loop() && !join->has_computed_keys()) {
            join->validate();
            for(bool build_side:{false,true}) {
                const auto input=build_side?join->build():join->stream();
                for(auto ordinal:join->key_ordinals(build_side)) {
                    const auto attribute=input->region()->output().at(ordinal);
                    const auto contract=native_physical::NativeHashContract({attribute->data_type()}).physical_contract();
                    const auto fact=hash_columns.emplace(attribute->expr_id(),contract);
                    require(fact.second || p::same_hash_contract(fact.first->second,contract),
                        "native broadcast key has conflicting comparison facts");
                }
            }
        }
    }
    auto &order_columns = facts.order_columns;
    const auto record_sort=[&](const e::PlanningBorrow<const NativeNarrowPlanningRDD> &owner) {
        const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(owner->region());
        require(bool(sort),"native Sort facts require their actual owner");
        require(!sort->sort_order().empty() && sort->test_spill_frequency()<=0,"native Sort requires ordering without Spark test-spill hooks");
        const auto parent=owner->parent();const auto certificate=owner->sort_binding();
        require(bool(certificate),"native Sort requires its actual native binding certificate");
        certificate->validate(*sort,parent->region()->output(),prepare_native_rdd_output_schema(*parent));
        if(sort->global()) require(parent->get_num_partitions()>0 &&
            sort->child()->output_partitioning()->satisfies(*sort->required_child_distribution()[0]),
            "native global Sort requires actual prepared OrderedDistribution");
        const auto orders = certificate->orders();
        const auto attributes = parent->region()->output();
        for(size_t i=0;i<orders.size();++i) {
            const auto ordinal=sort_key_ordinal(*certificate,orders,i,attributes);
            const auto attribute=attributes[ordinal];
            const auto fact=order_columns.emplace(attribute->expr_id(),OrderFact{attribute->data_type(),native_physical::comparison(attribute->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(attribute->data_type()),"native Sort key ExprId has conflicting native order type");
        }
    };
    for(const auto &region:lineage) {
        if(e::CurrentAccess::get().cast<const e::SortExec>(region.boundary->region()) && region.root==region.boundary)
            record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root));
        if(find_native_partition_input(*region.root)) {
            auto current=region.root;
            while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
                if(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()))record_sort(narrow);
                current=narrow->parent();
            }
        }
        if (const auto join = e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary)) {
            for (auto input : {join->left_input(), join->right_input()}) {
                const auto sort = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
                if (sort && sort->sort_binding()) record_sort(sort);
            }
            // The prepared Join owns its declared output ordering. An input
            // may already satisfy it via a computed producer and have no Sort RDD.
            if (e::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(join->region()) ||
                join->computed_input(false) || join->computed_input(true)) {
                const auto physical = join->region();
                const auto output = physical->output();
                for (const auto &order : physical->output_ordering()) {
                    const auto key = e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                    require(key && !native_value_codec_type(key->data_type()) &&
                        std::any_of(output.begin(), output.end(), [&](const auto &attribute) {
                            return attribute->expr_id() == key->expr_id() && same_key_reference(*key, *attribute);
                        }), "native ordered Join output key must identify its qualified scalar column");
                    const auto fact = order_columns.emplace(key->expr_id(),
                        OrderFact{key->data_type(), native_physical::comparison(key->data_type())});
                    require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                        "native ordered Join output conflicts with an existing comparison fact");
                }
            }
        }
        if (const auto broadcast = e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(region.boundary)) {
            const auto stream = broadcast->stream()->region()->output();
            const auto output = broadcast->region()->output();
            for (const auto &order : broadcast->region()->output_ordering()) {
                const auto key = e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                const auto owns_key = [&](const auto &attributes) {
                    return std::any_of(attributes.begin(), attributes.end(), [&](const auto &attribute) {
                        return attribute->expr_id() == key->expr_id() && same_key_reference(*key, *attribute);
                    });
                };
                require(key && !native_value_codec_type(key->data_type()) && owns_key(stream) && owns_key(output),
                    "native ordered Broadcast Join key must identify its qualified streamed output column");
                const auto fact = order_columns.emplace(key->expr_id(),
                    OrderFact{key->data_type(), native_physical::comparison(key->data_type())});
                require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                    "native ordered Broadcast Join output conflicts with an existing comparison fact");
            }
        }
        if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary);
                window && resolve_window_input(*window).hash_reader)
            record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(window->parent()));
        if (const auto candidate = e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary)) {
            // EnsureRequirements can keep an already ordered child, e.g. a Filter.
            // Its producer owns the order facts. Only an actual Sort has a certificate.
            const auto parent = candidate->parent();
            if (e::CurrentAccess::get().cast<const e::SortExec>(parent->region()))
                record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent));
        }
    }
    // Window's local DuckDB evaluator owns its sort, including when the
    // immediate child already satisfies PP ordering without a SortExec.
    // Bind the exact native keys in its frozen certificate; do not infer an
    // order/comparison fact from a display name or a same-type column.
    for(const auto &region:lineage)if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary)) {
        const auto &attributes=window->window_binding()->input_layout()->business_attributes();
        const c::AttributeSeq input(attributes);
        for(const auto &order:window->window_binding()->orders()) {
            const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            const auto ordinal=key?input.index_of(key->expr_id()):-1;
            require(key && ordinal>=0 && order->native_binding() && order->binding_matches_input(),
                "native Window order has no actual sealed input binding");
            const auto &binding=*order->native_binding();
            require(binding.input_type.EqualsIncludingCollation(attributes[size_t(ordinal)]->data_type()) &&
                binding.prepared_type.EqualsIncludingCollation(binding.input_type) && !native_value_codec_type(binding.input_type),
                "native Window order is outside the direct scalar comparison domain");
            const auto fact=order_columns.emplace(key->expr_id(),OrderFact{key->data_type(),native_physical::comparison(key->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                "native Window ordering identity has conflicting comparison facts");
        }
    }
    // TopK order facts come from its actual sealed phase, never a fake SortExec
    // or a same-name/type match. Candidate and Final bind the full child layout.
    for(const auto &region:lineage) if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.boundary)) {
        const auto &certificate=*topk->phase_binding();
        certificate.validate(*certificate.actual(),*topk->parent());
        const auto &attributes=certificate.input_layout()->business_attributes();
        require(certificate.orders().size()==certificate.input_ordinals().size(),"native TopK certificate key dimensions differ");
        for(size_t i=0;i<certificate.orders().size();++i) {
            const auto ordinal=certificate.input_ordinals().at(i);
            const auto order=certificate.orders().at(i);
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            require(ordinal<attributes.size() && reference && reference->expr_id()==attributes[ordinal]->expr_id() &&
                order->native_binding() && order->binding_matches_input(),"native TopK key lacks actual input binding");
            const auto &binding=*order->native_binding();
            require(binding.input_type.EqualsIncludingCollation(attributes[ordinal]->data_type()) &&
                binding.prepared_type.EqualsIncludingCollation(binding.input_type) && supports_direct_order_type(binding.input_type),
                "native TopK key requires the qualified direct scalar order domain");
            const auto &attribute=attributes[ordinal];
            const auto fact=order_columns.emplace(attribute->expr_id(),OrderFact{attribute->data_type(),native_physical::comparison(attribute->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(attribute->data_type()),
                "native TopK ExprId has conflicting native order facts");
        }
    }
    for(const auto &region:lineage)if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        const auto &phase=*aggregate->phase_binding();
        if(!phase.is_sort_aggregate())continue;
        for(const auto &order:phase.output_ordering()) {
            const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            require(bool(key),"native SortAggregate output ordering has no qualified attribute occurrence");
            const auto fact=order_columns.emplace(key->expr_id(),OrderFact{key->data_type(),native_physical::comparison(key->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                "native SortAggregate output ordering type conflicts with its producer");
        }
    }
    auto &state_columns = facts.state_columns;
    bool has_aggregate=false;
    for(const auto &region:lineage) if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        has_aggregate=true;const auto &phase=*aggregate->phase_binding();
        if(phase.phase()==c::AggregateMode::Complete)continue;
        const bool partial=phase.phase()==c::AggregateMode::Partial || phase.phase()==c::AggregateMode::PartialMerge;
        const auto attributes=partial?aggregate->region()->output():aggregate->parent()->region()->output();
        const auto &slots=partial?phase.buffer_output_ordinals():phase.buffer_input_ordinals();
        require(slots.size()==phase.states().size(),"native phase buffer/state signature width differs");
        for(size_t i=0;i<slots.size();++i) {
            const auto &attribute=attributes.at(slots[i]);
            require(attribute->data_type().EqualsIncludingCollation(phase.states()[i]->state_type()),"native phase buffer lost exact state type");
            const auto found=state_columns.emplace(attribute->expr_id(),phase.states()[i]);
            require(found.second || found.first->second->equals(*phase.states()[i]),"native state ExprId has conflicting owner identity");
        }
    }
    if(has_aggregate) for(const auto &attribute:root->region()->output()) {
        const auto type=attribute->data_type();
        if (private_wide_integer_result && !type.HasAlias() &&
                (type == duckdb::LogicalType::HUGEINT || type == duckdb::LogicalType::UHUGEINT))
            continue; // The private action owns and checks the native storage boundary.
        if (type.IsAggregateState() || !native_boundary_vector_type(type).EqualsIncludingCollation(type)) {
            const auto message="native aggregate public result needs an unimplemented Result owner native-value decode ("+
                root->region()->node_name()+", "+type.ToString()+")";
            require(false,message.c_str());
        }
        if (!is_duckdb_storage_scalar(type)) throw UnsupportedTypeEncoding(type);
    }
    auto &direct_aliases = facts.direct_aliases;
    auto &wide_union_values = facts.wide_union_values;
    for (const auto &region : lineage) {
        const auto united=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(region.boundary);
        if (!united) continue;
        const auto output=united->region()->output();
        for (size_t i=0;i<output.size();++i) {
            if (!output[i]->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT)) continue;
            united->validate();
            wide_union_values.insert(output[i]->expr_id());
            // Each occurrence contributes the value at the same position.
            // Share its storage type without sharing its ValueId or routing.
            for (const auto &parent : united->parents())
                wide_union_values.insert(parent->region()->output().at(i)->expr_id());
        }
    }
    const auto record_aliases=[&](e::PlanningBorrow<const NativeNarrowPlanningRDD> owner) {
        // Window upper P/F carries ordinal expression provenance below, not
        // an ordered-local certificate or globally inferred Alias identity.
        if(!owner || native_window_input(*owner))return;
        const auto mapping=native_ordered_local_input_mapping(*owner);
        if(!mapping)return;
        const auto child=owner->parent()->region()->output(),output=owner->region()->output();
        for(size_t i=0;i<output.size();++i) {
            if(!mapping->at(i))continue;
            const auto &actual=child.at(*mapping->at(i));
            if(output[i]->expr_id()==actual->expr_id())continue;
            const auto inserted=direct_aliases.emplace(output[i]->expr_id(),actual->expr_id());
            require(inserted.second || inserted.first->second==actual->expr_id(),"native Project alias has conflicting actual input occurrences");
        }
    };
    for(const auto &region:lineage) {
        record_aliases(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root));
        if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary))
            for(auto input:{join->left_input(),join->right_input()})
                while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input)) {
                    record_aliases(narrow);input=narrow->parent();
                }
    }
    for(const auto &region:lineage) if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.root)) {
        const auto &phase=*topk->phase_binding();
        if(phase.scope()!=NativeTakeOrderedScope::Final)continue;
        phase.validate(*phase.actual(),*topk->parent());
        const auto &input=phase.input_layout()->business_attributes();
        const auto output=phase.output_attributes();
        const auto &projects=phase.actual()->project_list();
        require(output.size()==projects.size(),"native TopK Final project/output width differs");
        for(size_t i=0;i<projects.size();++i) {
            c::Expression::Ptr expression=projects[i];
            while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
            if(!reference)continue; // Computed Final expressions keep their own ValueId.
            const auto found=std::find_if(input.begin(),input.end(),[&](const auto &attribute) {
                return reference->expr_id()==attribute->expr_id();
            });
            require(found!=input.end() && same_key_reference(*reference,**found),
                "native TopK Final direct projection lost its actual input occurrence");
            if(output[i]->expr_id()==(*found)->expr_id())continue;
            const auto inserted=direct_aliases.emplace(output[i]->expr_id(),(*found)->expr_id());
            require(inserted.second || inserted.first->second==(*found)->expr_id(),
                "native TopK Final alias has conflicting actual value identity");
        }
    }
    // Hash facts can originate downstream of an Alias; ordering facts normally
    // originate upstream. Propagate both directions only over proven identity.
    for(size_t pass=0;pass<=direct_aliases.size();++pass) {
        bool changed=false;
        for(const auto &alias:direct_aliases) {
            for(const auto &edge:{std::make_pair(alias.first,alias.second),std::make_pair(alias.second,alias.first)}) {
                if (wide_union_values.count(edge.first))
                    changed|=wide_union_values.insert(edge.second).second;
                if(const auto fact=hash_columns.find(edge.first);fact!=hash_columns.end()) {
                    const auto copy=fact->second;const auto inserted=hash_columns.emplace(edge.second,copy);
                    require(inserted.second || p::same_hash_contract(inserted.first->second,copy),"native Alias has conflicting Hash comparison facts");changed|=inserted.second;
                }
                if(const auto fact=order_columns.find(edge.first);fact!=order_columns.end()) {
                    const auto copy=fact->second;const auto inserted=order_columns.emplace(edge.second,copy);
                    require(inserted.second || inserted.first->second.type.EqualsIncludingCollation(copy.type),"native Alias has conflicting Sort comparison facts");changed|=inserted.second;
                }
            }
        }
        if(!changed)break;
    }
}
} // namespace lemo::native_rdd_execution_detail
