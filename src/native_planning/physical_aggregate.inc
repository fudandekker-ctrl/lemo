// Included inside NativePlanningSession::Impl. State transport uses native
// column batches at Shuffle boundaries; the physical graph owns every phase.
bool state_aggregate_eligible(const d::LogicalAggregate &aggregate) {
    if (aggregate.expressions.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1)
        return false;
    if (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size())
        return false;
    for (const auto &expression : aggregate.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
        const auto &call = expression->Cast<d::BoundAggregateExpression>();
        const auto &function = call.Function();
        const auto name = function.GetName().GetIdentifierName();
        if (name != "count" && name != "count_star" && name != "sum" && name != "avg" && name != "min" && name != "max")
            return false;
        if (call.IsDistinct() || call.GetFilter() || call.GetOrderBys() ||
            call.StateExportMode() != d::AggregateStateExportMode::NONE ||
            !function.HasGetStateTypeCallback() || !function.HasStateCombineCallback()) return false;
        if ((name == "sum" || name == "avg") &&
            (call.GetChildren().size() != 1 || !call.GetChildren().front()->GetReturnType().IsNumeric())) return false;
        if (name == "min" || name == "max") {
            const auto &type = call.GetReturnType();
            const auto id = type.id();
            if (!type.IsNumeric() && id != d::LogicalTypeId::BOOLEAN && id != d::LogicalTypeId::DATE &&
                id != d::LogicalTypeId::TIME && id != d::LogicalTypeId::TIMESTAMP &&
                id != d::LogicalTypeId::TIMESTAMP_TZ && id != d::LogicalTypeId::UUID) return false;
        }
        // Capability selection happens before constructing partial phases. Only
        // an unsupported column layout declines this optional optimization;
        // native binding errors still propagate.
        auto exported = d::ExportAggregateFunction::Bind(
            d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(call.Copy()));
        try { (void)native_boundary_storage_type(exported->GetReturnType()); }
        catch (const UnsupportedTypeEncoding &) { return false; }
    }
    return true;
}
// Closure families may own several aggregates. Keep their existing conservative
// construction if any aggregate cannot use the selected state representation.
bool state_aggregate_subtree_eligible(const d::LogicalOperator &op) {
    if (op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
        !state_aggregate_eligible(op.Cast<d::LogicalAggregate>())) return false;
    for (const auto &child : op.children)
        if (!state_aggregate_subtree_eligible(*child)) return false;
    return true;
}
NativeRegionInput state_input(p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    // Query-wide proxy identities are normalized to bounded Task-local ports
    // during encoding, just like ordinary native regions.
    require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "state region proxy identity exhausted");
    NativeTaskSource source{next_proxy++, "physical-state-input-" + std::to_string(session.value) + "-" +
        std::to_string(next_region), p::physical_wire_schema(draft.plan().output(parent).columns)};
    auto proxy = native_source_definition(source);
    const auto &columns = draft.plan().output(parent).columns;
    for (size_t i = 0; i < columns.size(); ++i) proxy.types[i] = computational_type(columns[i]);
    register_native_fragment_source(*connection, proxy);
    return {0, parent, std::move(proxy)};
}
p::NodeDescription state_description(p::OutputRef parent, p::Columns columns,
                                     p::ConsumptionDomain domain, const p::DraftPhysicalPlan &draft) {
    const auto &input_columns = draft.plan().output(parent).columns;
    p::InputPort input; input.port = 0; input.producer = parent; input.columns = input_columns; input.domain = domain;
    for (size_t i = 0; i < input_columns.size(); ++i)
        input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input_columns[i].value});
    return {allocate_id<p::NodeId>(next_node), {std::move(input)}, {output(std::move(columns))},
        {region_id()}, {{}, "explicit native aggregate state phase"}};
}
void remember_state(const p::NodeDescription &description, NativeLogicalPlan body, NativeRegionInput input,
                    const d::vector<d::ColumnBinding> &logical_bindings) {
    NativeRegionInfo info{description.regions.front(), description.id,
        description.outputs, {input}, {}};
    const auto &columns = description.inputs.front().columns;
    d::LogicalOperator *proxy = nullptr;
    std::function<void(d::LogicalOperator &)> find_proxy = [&](d::LogicalOperator &op) {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
            const auto sources = native_fragment_sources(op);
            if (sources.size() == 1 && sources.front().port == input.proxy.port) {
                require(!proxy, "state region proxy occurs more than once"); proxy = &op;
            }
        }
        for (auto &child : op.children) find_proxy(*child);
    };
    find_proxy(*body.root);
    require(proxy, "state region has no declared proxy input");
    const auto bindings = proxy->GetColumnBindings();
    require(bindings.size() == columns.size(), "state region proxy input width differs");
    for (size_t i = 0; i < columns.size(); ++i)
        info.bindings.push_back({info.ref, {input.producer, static_cast<uint32_t>(i), columns[i].value},
            bindings[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
    remember(std::move(info), std::move(body), logical_bindings);
}
d::unique_ptr<d::ParsedExpression> state_column(const std::string &name) {
    return d::make_uniq<d::ColumnRefExpression>(d::Identifier(name));
}
d::unique_ptr<d::ParsedExpression> state_function(const char *name,
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments) {
    return d::make_uniq<d::FunctionExpression>(d::Identifier(name), std::move(arguments));
}
NativeLogicalPlan state_consumer(const NativeRegionInput &input, size_t groups,
        const d::vector<d::LogicalType> &state_types) {
    auto query = d::make_uniq<d::SelectNode>();
    // TableFunction may bind its columns, so construct it before entering the
    // context transaction used by the explicit Binder below.
    query->from_table = connection->TableFunction(native_source_function(input.proxy.port))->GetTableRef();
    for (size_t i = 0; i < groups; ++i) {
        query->select_list.push_back(state_column(input.proxy.names[i]));
        query->groups.group_expressions.push_back(state_column(input.proxy.names[i]));
    }
    for (size_t i = 0; i < state_types.size(); ++i) {
        require(input.proxy.types[groups + i].EqualsIncludingCollation(state_types[i]),
            "aggregate phase input state type differs");
        auto expression = state_column(input.proxy.names[groups + i]);
        {
            d::vector<d::unique_ptr<d::ParsedExpression>> combine;
            combine.push_back(std::move(expression));
            expression = state_function("combine_aggr", std::move(combine));
        }
        {
            d::vector<d::unique_ptr<d::ParsedExpression>> consume;
            consume.push_back(std::move(expression));
            expression = state_function("finalize", std::move(consume));
        }
        query->select_list.push_back(std::move(expression));
    }
    NativeLogicalPlan result;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto bound = binder->Bind(*query);
        result.root = std::move(bound.plan); result.root->ResolveOperatorTypes();
        result.types = result.root->types;
        result.names = std::move(bound.names);
        d::Planner::VerifyPlan(*connection->context, result.root);
    });
    return result;
}
std::optional<p::OutputRef> build_state_aggregate(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                               const std::vector<uint32_t> &path) {
    if (op.type != d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) return {};
    auto &aggregate = op.Cast<d::LogicalAggregate>();
    if (!state_aggregate_eligible(aggregate)) return {};
    require(op.children.size() == 1, "state aggregate input arity");
    const auto final_types = op.types; // No implicit HUGEINT-to-DECIMAL narrowing.
    const size_t groups = aggregate.groups.size();
    auto child_path = path; child_path.push_back(0);
    const auto parent = build(*op.children.front(), draft, std::move(child_path));

    auto partial_input = state_input(parent, draft);
    auto proxy_query = connection->TableFunction(native_source_function(partial_input.proxy.port))->GetQueryNode();
    NativeLogicalPlan partial;
    d::vector<d::LogicalType> state_types;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::LogicalPlanStatement statement(op.Copy(*connection->context));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        auto local = std::move(bound.plan); local->ResolveOperatorTypes();
        const auto before = local->children.front()->GetColumnBindings();
        auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
        auto seed = child_binder->Bind(*proxy_query); seed.plan->ResolveOperatorTypes();
        const auto after = seed.plan->GetColumnBindings();
        require(before.size() == after.size(), "state aggregate input binding width");
        d::BindingReplacementGraph replacements;
        for (size_t i = 0; i < before.size(); ++i) {
            bool repeated = false;
            for (size_t j = 0; j < i; ++j) repeated |= before[j] == before[i];
            if (!repeated) replacements.Add(before[i], after[i]);
        }
        local->children.front() = std::move(seed.plan);
        d::ColumnBindingRewrite::ApplyToChild(local, 0, before, replacements);
        for (auto &expression : local->expressions) {
            auto call = d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(std::move(expression));
            expression = d::ExportAggregateFunction::Bind(std::move(call));
            state_types.push_back(expression->GetReturnType());
        }
        local->ResolveOperatorTypes();
        // Aggregate phases use native state vectors. Only the Shuffle
        // boundary adapts their column storage; there is no row envelope.
        partial.root = std::move(local); partial.types = partial.root->types;
        for (size_t i = 0; i < partial.types.size(); ++i) partial.names.emplace_back("__physical_state_" + std::to_string(i));
        d::Planner::VerifyPlan(*connection->context, partial.root);
    });
    p::Columns state_columns;
    p::AggregateSpec partial_spec; partial_spec.buckets = buckets;
    for (size_t i = 0; i < groups; ++i) {
        auto key = value_ref(*aggregate.groups[i], *op.children.front(), parent, draft);
        partial_spec.groups.push_back(key);
        state_columns.push_back(draft.plan().output(parent).columns[key.ordinal]);
    }
    for (size_t i = 0; i < state_types.size(); ++i) {
        p::PhysicalColumn column{allocate_id<p::ValueId>(next_value), "__state_" + std::to_string(i),
            native_boundary_storage_type(state_types[i]),
            native_boundary_storage_type(state_types[i]) != d::LogicalType::BLOB, p::ValueRole::AggregateState, comparison(state_types[i])};
        state_columns.push_back(column);
        const auto &call = aggregate.expressions[i]->Cast<d::BoundAggregateExpression>();
        d::vector<d::LogicalType> arguments;
        for (const auto &argument : call.GetChildren()) arguments.push_back(argument->GetReturnType());
        partial_spec.states.push_back({"v2.0.0",call.Function().GetName().GetIdentifierName() + ":" + state_types[i].ToString(),
            std::string("CSPARK_NATIVE_IO_1:") + native_fragment_build_id, std::vector<d::LogicalType>(arguments.begin(), arguments.end()), {column}});
    }
    auto partial_description = state_description(parent,state_columns,p::ConsumptionDomain::PerPartition,draft);
    partial_spec.computation = partial_description.regions.front();
    const p::OutputRef partial_ref{partial_description.id,0};
    const auto partial_bindings = partial.root->GetColumnBindings();
    remember_state(partial_description,std::move(partial),std::move(partial_input),partial_bindings);
    regions.at(partial_description.regions.front().region).info.state_signatures = partial_spec.states;
    regions.at(partial_description.regions.front().region).info.aggregate_phase = p::PhysicalNodeKind::PartialAggregate;
    auto partial_node = std::make_unique<p::PartialAggregateNode>(partial_description,partial_spec);
    freeze_computation(*partial_node); draft.add_node(std::move(partial_node));
    // Final consumes the complete group domain and lets DuckDB combine and
    // finalize in one native pipeline. No intermediate state output/Exchange.
    auto final_input = state_input(partial_ref,draft);
    auto final = state_consumer(final_input,groups,state_types);
    require(final.root->types == op.types, "final state phase changed original aggregate types");
    p::Columns final_columns;
    for (size_t i = 0; i < groups; ++i) final_columns.push_back(state_columns[i]);
    for (size_t i = groups; i < final_types.size(); ++i) {
        const auto name = aggregate.expressions[i-groups]->Cast<d::BoundAggregateExpression>()
            .Function().GetName().GetIdentifierName();
        final_columns.push_back({allocate_id<p::ValueId>(next_value),"__aggregate_" + std::to_string(i-groups),
            native_boundary_storage_type(final_types[i]),
            name != "count" && name != "count_star", boundary_role(final_types[i]), comparison(op.types[i])});
    }
    auto final_description = state_description(partial_ref,std::move(final_columns),
        groups ? p::ConsumptionDomain::CoPartitioned : p::ConsumptionDomain::Complete,draft);
    auto final_spec = partial_spec; final_spec.groups.clear(); final_spec.computation = final_description.regions.front();
    for (size_t i = 0; i < groups; ++i)
        final_spec.groups.push_back({partial_ref,static_cast<uint32_t>(i),state_columns[i].value});
    if (groups) {
        p::HashContract contract{"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {}, {}};
        for (size_t i = 0; i < groups; ++i) {
            contract.key_types.push_back(state_columns[i].type);
            contract.comparisons.push_back(state_columns[i].comparison);
        }
        final_spec.hash = std::move(contract);
    }
    remember_state(final_description,std::move(final),std::move(final_input),op.GetColumnBindings());
    regions.at(final_description.regions.front().region).info.state_signatures = final_spec.states;
    regions.at(final_description.regions.front().region).info.aggregate_phase = p::PhysicalNodeKind::FinalAggregate;
    const p::OutputRef result{final_description.id,0};
    auto final_node = std::make_unique<p::FinalAggregateNode>(final_description,std::move(final_spec));
    freeze_computation(*final_node); draft.add_node(std::move(final_node));
    return result;
}
