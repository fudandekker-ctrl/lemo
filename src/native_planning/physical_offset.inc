p::OutputRef build_distributed_offset(d::LogicalOperator &op,p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    const auto &limit=op.Cast<d::LogicalLimit>();
    const uint64_t skip=limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE?limit.offset_val.GetConstantValue():0;
    auto child_path=path;child_path.push_back(0);
    auto data=build(*op.children[0],draft,std::move(child_path));
    const auto requested_order=semantic_order[data];
    if(!requested_order.empty()) {
        const auto &parent=draft.plan().node(data.node);
        const auto *sort=dynamic_cast<const p::SortNode *>(&parent);
        std::set<p::ValueId> retained_values;bool repeated_value=false;
        for(const auto &column:parent.outputs()[0].columns)repeated_value |= !retained_values.insert(column.value).second;
        if(repeated_value || !sort || sort->inputs().empty() || draft.plan().node(sort->inputs()[0].producer.node).kind()!=p::PhysicalNodeKind::Exchange ||
            dynamic_cast<const p::ExchangeNode &>(draft.plan().node(sort->inputs()[0].producer.node)).parameters().mode!=p::ExchangeMode::Range) {
            // Re-establish an explicit Range output after retained Project/Filter
            // boundaries. Reuse their materialization; never rebuild the parent.
            if(!range_sort)return relational(op,{data},draft,path);
            d::unique_ptr<d::LogicalOperator> ordered;
            connection->context->RunFunctionInTransaction([&] {
                const auto bindings=op.children[0]->GetColumnBindings();
                d::vector<d::BoundOrderByNode> keys;
                for(const auto &key:requested_order) {
                    require(key.value.ordinal<bindings.size(),"Offset retained order position is missing");
                    keys.emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                        key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,
                        d::make_uniq<d::BoundColumnRefExpression>(op.children[0]->types[key.value.ordinal],bindings[key.value.ordinal]));
                }
                ordered=d::make_uniq<d::LogicalOrder>(std::move(keys));
                ordered->children.push_back(op.children[0]->Copy(*connection->context));ordered->ResolveOperatorTypes();
            });
            const auto ranged=build_range_sort(*ordered,draft,path,data);
            if(!ranged)return relational(op,{data},draft,path);
            data=*ranged;
        }
    }
    const auto columns=draft.plan().output(data).columns;
    const auto metadata_columns=[&] {
        p::Columns result;
        for(const auto *name:{"__offset_partition","__offset_rows"})
            result.push_back({allocate_id<p::ValueId>(next_value),name,d::LogicalType::BIGINT,false,p::ValueRole::Business,comparison(d::LogicalType::BIGINT)});
        return result;
    };
    const auto add_phase=[&](p::OffsetPhase phase,const std::vector<p::OutputRef> &parents,p::Columns output_columns,
            const p::SortKeys &order) {
        auto description=range_description(parents,std::move(output_columns),draft,true);
        description.logical.reason="explicit distributed OFFSET prefix phase";
        description.inputs[0].domain=phase==p::OffsetPhase::Prefix?p::ConsumptionDomain::Complete:p::ConsumptionDomain::PerPartition;
        if(phase==p::OffsetPhase::Apply) {
            description.inputs[1].kind=p::InputKind::Metadata;
            description.inputs[1].domain=p::ConsumptionDomain::ReplicatedBuild;
        }
        p::OffsetSpec spec{phase,description.regions[0],skip,order};
        NativeOffsetContract contract;contract.role=static_cast<NativeOffsetRole>(phase);contract.offset=skip;
        std::vector<NativeRegionInput> inputs;
        std::vector<NativeFragmentSource> sources;
        for(size_t side=0;side<parents.size();++side) {
            inputs.push_back(range_input(static_cast<uint32_t>(side),parents[side],draft));
            sources.push_back(inputs.back().proxy);
        }
        contract.data_port=sources[0].port;
        if(phase==p::OffsetPhase::Apply)contract.metadata_port=sources[1].port;
        for(const auto &key:order) {
            contract.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});
            contract.key_types.push_back(key.comparison.domain);
        }
        auto body=native_offset_plan(*connection,contract,sources);
        const auto bindings=body.root->GetColumnBindings();
        require(body.types.size()==description.outputs[0].columns.size(),"Offset phase output width differs");
        remember_range(description,std::move(body),std::move(inputs),phase==p::OffsetPhase::Apply?op.GetColumnBindings():bindings);
        const p::OutputRef ref{description.id,0};
        auto node=std::make_unique<p::OffsetNode>(description,std::move(spec));
        freeze_computation(*node);draft.add_node(std::move(node));return ref;
    };
    const auto count=add_phase(p::OffsetPhase::Count,{data},metadata_columns(),{});
    auto gather=range_description({count},draft.plan().output(count).columns,draft,false);
    const p::OutputRef gathered{gather.id,0};
    p::ExchangeSpec gather_spec;gather_spec.mode=p::ExchangeMode::Gather;gather_spec.buckets=1;
    draft.add_node(std::make_unique<p::ExchangeNode>(std::move(gather),gather_spec));
    const auto prefix=add_phase(p::OffsetPhase::Prefix,{gathered},metadata_columns(),{});
    auto broadcast=range_description({prefix},draft.plan().output(prefix).columns,draft,false);
    const p::OutputRef replicated{broadcast.id,0};
    p::ExchangeSpec broadcast_spec;broadcast_spec.mode=p::ExchangeMode::Broadcast;broadcast_spec.buckets=1;
    draft.add_node(std::make_unique<p::ExchangeNode>(std::move(broadcast),broadcast_spec));
    const auto order=semantic_order[data];
    const auto result=add_phase(p::OffsetPhase::Apply,{data,replicated},columns,order);
    semantic_order[result]=remap_order(order,result,columns);
    return result;
}
