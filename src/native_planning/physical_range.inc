// Included inside Impl: fixed ExistingNativeRangeV1 templates, not a new router.
NativeRegionInput range_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    require(next_proxy && next_proxy <= 128, "Range proxy port exhausted");
    NativeTaskSource source{next_proxy++, "physical-range-input-" + std::to_string(session.value) + "-" +
        std::to_string(next_region), p::physical_wire_schema(draft.plan().output(parent).columns)};
    auto proxy = native_source_definition(source);
    register_native_fragment_source(*connection, proxy);
    return {port,parent,std::move(proxy)};
}
p::NodeDescription range_description(const std::vector<p::OutputRef> &parents, p::Columns columns,
        const p::DraftPhysicalPlan &draft, bool computation) {
    p::NodeDescription description;
    description.id = allocate_id<p::NodeId>(next_node);
    description.outputs = {output(std::move(columns))};
    if (computation) description.regions = {region_id()};
    description.logical.reason = "explicit ExistingNativeRangeV1 phase";
    for (size_t side = 0; side < parents.size(); ++side) {
        p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
        input.columns = draft.plan().output(parents[side]).columns;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i),static_cast<uint32_t>(i),input.columns[i].value});
        description.inputs.push_back(std::move(input));
    }
    return description;
}
void remember_range(const p::NodeDescription &description, NativeLogicalPlan body,
        std::vector<NativeRegionInput> inputs, const d::vector<d::ColumnBinding> &logical_bindings) {
    NativeRegionInfo info{description.regions.front(),description.id,
        description.outputs,std::move(inputs),{}};
    for (const auto &input : info.inputs) {
        d::LogicalOperator *proxy = nullptr;
        std::function<void(d::LogicalOperator &)> find_proxy = [&](d::LogicalOperator &op) {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() == 1 && sources.front().port == input.proxy.port) {
                    require(!proxy, "Range proxy occurs more than once"); proxy = &op;
                }
            }
            for (auto &child : op.children) find_proxy(*child);
        };
        find_proxy(*body.root); require(proxy, "Range region has no declared input proxy");
        const auto bindings = proxy->GetColumnBindings();
        const auto &columns = description.inputs.at(input.port).columns;
        require(bindings.size() == columns.size(), "Range input proxy width differs");
        for (size_t i = 0; i < columns.size(); ++i)
            info.bindings.push_back({info.ref,{input.producer,static_cast<uint32_t>(i),columns[i].value},
                bindings[i],NativeBindingDirection::Input,input.port,static_cast<uint32_t>(i)});
    }
    if (!description.outputs[0].columns.empty() && description.outputs[0].columns.back().role == p::ValueRole::Bucket) {
        // The last storage column belongs to the Shuffle writer, not to a
        // DuckDB expression. Native output carries two borrowed bounds columns.
        const auto &columns = description.outputs[0].columns;
        const auto bindings = body.root->GetColumnBindings();
        require(bindings.size() == columns.size() + 1, "Range route batch width");
        for (size_t i = 0; i + 1 < columns.size(); ++i)
            info.bindings.push_back({info.ref,{{info.node,0},static_cast<uint32_t>(i),columns[i].value},
                bindings[i],NativeBindingDirection::Output,0,static_cast<uint32_t>(i)});
        const auto id = info.ref.region;
        require(regions.emplace(id,Region{std::move(info),std::move(body)}).second,"duplicate Range route region");
    } else remember(std::move(info),std::move(body),logical_bindings);
}
std::optional<p::OutputRef> build_range_sort(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                          const std::vector<uint32_t> &path) {
    if (op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY || buckets <= 1) return {};
    auto &original_order = op.Cast<d::LogicalOrder>();
    if (original_order.orders.size() != 1 || op.children.size() != 1) return {};
    const auto &order = original_order.orders.front();
    if (order.expression->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
        !native_range_type(order.expression->GetReturnType()) ||
        (order.type != d::OrderType::ASCENDING && order.type != d::OrderType::DESCENDING) ||
        (order.null_order != d::OrderByNullType::NULLS_FIRST && order.null_order != d::OrderByNullType::NULLS_LAST)) return {};
    auto child_path = path; child_path.push_back(0);
    const auto data_ref = build(*op.children.front(),draft,std::move(child_path));
    const auto key = value_ref(*order.expression,*op.children.front(),data_ref,draft);
    const auto key_type = order.expression->GetReturnType();
    const bool descending = order.type == d::OrderType::DESCENDING;
    const bool nulls_first = order.null_order == d::OrderByNullType::NULLS_FIRST;
    const p::SortKey selected{key,descending,nulls_first,comparison(key_type)};
    const auto data_columns = draft.plan().output(data_ref).columns;
    const auto business_columns = inherited_columns(op,{data_ref},draft);
    const auto columns = [&] {
        p::Columns value;
        for(const auto *name : {"__range_low","__range_high"})value.push_back({allocate_id<p::ValueId>(next_value),
            name,data_columns[key.ordinal].type,true,p::ValueRole::BoundsMetadata,comparison(key_type)});
        return value;
    };
    const auto remember_bounds = [&](const p::NodeDescription &description,p::OutputRef input,bool final) {
        auto bound_input=range_input(0,input,draft);
        auto query=connection->TableFunction(native_source_function(bound_input.proxy.port))->GetQueryNode();
        NativeLogicalPlan body;
        connection->context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection->context);auto seed=binder->Bind(*query);
            seed.plan->ResolveOperatorTypes();const auto bindings=seed.plan->GetColumnBindings();
            d::vector<d::unique_ptr<d::Expression>> aggregates;d::FunctionBinder functions(*binder);
            for(size_t i=0;i<2;++i) {
                auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection->context,
                    d::QualifiedName("system","main",d::Identifier(i?"max":"min")));
                auto function=entry.functions.GetFunctionByArguments(*connection->context,{key_type});
                d::vector<d::unique_ptr<d::Expression>> arguments;
                arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,bindings[final?i:key.ordinal]));
                aggregates.push_back(functions.BindAggregateFunction(std::move(function),std::move(arguments)));
            }
            auto aggregate=d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(aggregates));
            aggregate->children.push_back(std::move(seed.plan));aggregate->ResolveOperatorTypes();
            body=native_plan(std::move(aggregate),description.outputs[0].columns);
        });
        const auto bindings=body.root->GetColumnBindings();remember_range(description,std::move(body),{bound_input},bindings);
    };
    auto partial_columns=columns();
    auto partial=range_description({data_ref},partial_columns,draft,true);
    partial.inputs[0].domain=p::ConsumptionDomain::PerPartition;
    const p::OutputRef partial_ref{partial.id,0};
    p::BoundsSpec partial_spec{p::BoundsId(partial.id.value),{selected},buckets,p::BoundsAlgorithm::ExistingNativeRangeV1,p::BoundsPhase::Partial};
    remember_bounds(partial,data_ref,false);
    auto partial_node=std::make_unique<p::RangeBoundsNode>(partial,partial_spec);
    freeze_computation(*partial_node);draft.add_node(std::move(partial_node));
    auto gather=range_description({partial_ref},partial_columns,draft,false);
    const p::OutputRef gather_ref{gather.id,0};
    p::ExchangeSpec gather_spec;gather_spec.mode=p::ExchangeMode::Gather;gather_spec.buckets=1;
    draft.add_node(std::make_unique<p::ExchangeNode>(gather,gather_spec));
    auto bounds_columns=columns();
    auto bounds=range_description({gather_ref},bounds_columns,draft,true);
    bounds.inputs[0].domain=p::ConsumptionDomain::Complete;
    const p::BoundsId bounds_id(bounds.id.value);const p::OutputRef bounds_ref{bounds.id,0};
    auto bounds_key=selected;bounds_key.value={gather_ref,0,partial_columns[0].value};
    p::BoundsSpec bounds_spec{bounds_id,{bounds_key},buckets,p::BoundsAlgorithm::ExistingNativeRangeV1,p::BoundsPhase::Final};
    remember_bounds(bounds,gather_ref,true);
    auto bounds_node=std::make_unique<p::RangeBoundsNode>(bounds,bounds_spec);
    freeze_computation(*bounds_node);draft.add_node(std::move(bounds_node));
    auto broadcast = range_description({bounds_ref},bounds_columns,draft,false);
    const p::OutputRef broadcast_ref{broadcast.id,0};
    p::ExchangeSpec broadcast_spec; broadcast_spec.mode = p::ExchangeMode::Broadcast; broadcast_spec.buckets = 1;
    draft.add_node(std::make_unique<p::ExchangeNode>(broadcast,broadcast_spec));
    auto route_columns = data_columns;
    const auto bucket_value = allocate_id<p::ValueId>(next_value);
    route_columns.push_back({bucket_value,"__range_bucket",d::LogicalType::BIGINT,false,p::ValueRole::Bucket,comparison(d::LogicalType::BIGINT)});
    auto route = range_description({data_ref,broadcast_ref},route_columns,draft,true);
    route.inputs[1].kind = p::InputKind::Metadata;
    route.inputs[1].domain = p::ConsumptionDomain::ReplicatedBuild;
    const p::OutputRef route_ref{route.id,0};
    p::RouteSpec route_spec{bounds_id,{selected},buckets,bucket_value};
    auto route_data = range_input(0,data_ref,draft), route_bounds = range_input(1,broadcast_ref,draft);
    auto data_query = connection->TableFunction(native_source_function(route_data.proxy.port))->GetQueryNode();
    auto extrema_query = connection->TableFunction(native_source_function(route_bounds.proxy.port))->GetQueryNode();
    NativeLogicalPlan route_body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto left_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto right_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto left = left_binder->Bind(*data_query), right = right_binder->Bind(*extrema_query);
        left.plan->ResolveOperatorTypes(); right.plan->ResolveOperatorTypes();
        const auto left_bindings = left.plan->GetColumnBindings(), right_bindings = right.plan->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i = 0; i < data_columns.size(); ++i)
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(left.plan->types[i],left_bindings[i]));
        for (size_t i = 0; i < 2; ++i)
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,right_bindings[i]));
        auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
        projection->children.push_back(d::make_uniq<d::LogicalCrossProduct>(std::move(left.plan),std::move(right.plan)));
        projection->ResolveOperatorTypes();
        auto batch_columns = data_columns;
        batch_columns.insert(batch_columns.end(),bounds_columns.begin(),bounds_columns.end());
        route_body = native_plan(std::move(projection),batch_columns);
    });
    const auto route_bindings = route_body.root->GetColumnBindings();
    remember_range(route,std::move(route_body),{route_data,route_bounds},route_bindings);
    auto route_node = std::make_unique<p::RangeRouteNode>(route,route_spec);
    freeze_computation(*route_node); draft.add_node(std::move(route_node));
    auto exchange = range_description({route_ref},route_columns,draft,false);
    const p::OutputRef exchange_ref{exchange.id,0};
    auto routed_key = selected; routed_key.value.output = route_ref;
    p::ExchangeSpec exchange_spec; exchange_spec.mode = p::ExchangeMode::Range; exchange_spec.buckets = buckets;
    exchange_spec.bounds = bounds_id; exchange_spec.range_order = {routed_key};
    exchange_spec.keys = {{route_ref,static_cast<uint32_t>(data_columns.size()),bucket_value}};
    draft.add_node(std::make_unique<p::ExchangeNode>(exchange,exchange_spec));
    auto sorted = range_description({exchange_ref},business_columns,draft,true);
    const p::OutputRef result{sorted.id,0};
    auto sort_key = selected; sort_key.value.output = exchange_ref;
    p::OrderSpec sort_spec{{sort_key},p::OrderScope::PartitionLocal};
    auto sort_input = range_input(0,exchange_ref,draft);
    auto sorted_query = connection->TableFunction(native_source_function(sort_input.proxy.port))->GetQueryNode();
    const auto original_child_bindings = op.children.front()->GetColumnBindings();
    const auto original_output_bindings = op.GetColumnBindings();
    NativeLogicalPlan sort_body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto seed = binder->Bind(*sorted_query); seed.plan->ResolveOperatorTypes();
        const auto bindings = seed.plan->GetColumnBindings();
        d::vector<d::BoundOrderByNode> orders;
        orders.emplace_back(order.type,order.null_order,d::make_uniq<d::BoundColumnRefExpression>(key_type,bindings[key.ordinal]));
        auto local_sort = d::make_uniq<d::LogicalOrder>(std::move(orders));
        local_sort->children.push_back(std::move(seed.plan)); local_sort->ResolveOperatorTypes();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (const auto &binding : original_output_bindings) {
            const auto found = std::find(original_child_bindings.begin(),original_child_bindings.end(),binding);
            require(found != original_child_bindings.end(),"Range output slot is not inherited from data");
            const auto ordinal = static_cast<size_t>(found-original_child_bindings.begin());
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(local_sort->types[ordinal],bindings[ordinal]));
        }
        auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
        projection->children.push_back(std::move(local_sort)); projection->ResolveOperatorTypes();
        sort_body = native_plan(std::move(projection),business_columns);
    });
    remember_range(sorted,std::move(sort_body),{sort_input},original_output_bindings);
    auto sorted_node = std::make_unique<p::SortNode>(sorted,sort_spec);
    freeze_computation(*sorted_node);
    draft.add_node(std::move(sorted_node));
    semantic_order[result] = remap_order({sort_key},result,business_columns);
    return result;
}
