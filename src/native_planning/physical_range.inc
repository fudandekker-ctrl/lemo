// Included inside Impl: fixed ExistingNativeRangeV1 templates, not a new router.
NativeRegionInput range_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    require(next_proxy && next_proxy <= 128, "Range proxy port exhausted");
    NativeTaskSource source{next_proxy++, "physical-range-input-" + std::to_string(session.value) + "-" +
        std::to_string(next_region), p::physical_wire_schema(draft.plan().output(parent).columns)};
    auto proxy = native_source_definition(source);
    const auto &columns = draft.plan().output(parent).columns;
    for (size_t i=0;i<columns.size();++i) proxy.types[i]=computational_type(columns[i]);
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
    remember(std::move(info),std::move(body),logical_bindings);
}
std::optional<p::OutputRef> build_range_sort(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                          const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data = {}) {
    if (op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY || buckets <= 1) return {};
    auto &original_order = op.Cast<d::LogicalOrder>();
    if (original_order.orders.empty() || op.children.size() != 1) return {};
    const auto &order = original_order.orders.front();
    if (order.expression->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
        !native_range_type(order.expression->GetReturnType()) ||
        (order.type != d::OrderType::ASCENDING && order.type != d::OrderType::DESCENDING) ||
        (order.null_order != d::OrderByNullType::NULLS_FIRST && order.null_order != d::OrderByNullType::NULLS_LAST)) return {};
    auto child_path = path; child_path.push_back(0);
    const auto data_ref = existing_data ? *existing_data : build(*op.children.front(),draft,std::move(child_path));
    const auto key = value_ref(*order.expression,*op.children.front(),data_ref,draft);
    const auto key_type = order.expression->GetReturnType();
    const bool descending = order.type == d::OrderType::DESCENDING;
    const bool nulls_first = order.null_order == d::OrderByNullType::NULLS_FIRST;
    const p::SortKey selected{key,descending,nulls_first,comparison(key_type)};
    const auto data_columns = draft.plan().output(data_ref).columns;
    const auto business_columns = inherited_columns(op,{data_ref},draft);
    p::Columns bounds_columns;
    for (const auto *name : {"__range_low","__range_high"})
        bounds_columns.push_back({allocate_id<p::ValueId>(next_value),name,data_columns[key.ordinal].type,true,
            p::ValueRole::BoundsMetadata,comparison(key_type)});
    auto summary = range_description({data_ref},bounds_columns,draft,true);
    const p::BoundsId bounds_id(summary.id.value);
    const p::OutputRef summary_ref{summary.id,0};
    p::BoundsSpec summary_spec{bounds_id,{selected},buckets,p::BoundsAlgorithm::LocalExtremaV1};
    auto summary_input = range_input(0,data_ref,draft);
    auto summary_query = connection->TableFunction(native_source_function(summary_input.proxy.port))->GetQueryNode();
    NativeLogicalPlan summary_body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto seed = binder->Bind(*summary_query); seed.plan->ResolveOperatorTypes();
        const auto bindings = seed.plan->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> aggregates;
        d::FunctionBinder functions(*binder);
        for (const auto *name : {"min","max"}) {
            auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection->context,
                d::QualifiedName("system","main",d::Identifier(name)));
            auto function = entry.functions.GetFunctionByArguments(*connection->context,{key_type});
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,bindings[key.ordinal]));
            aggregates.push_back(functions.BindAggregateFunction(std::move(function),std::move(arguments)));
        }
        auto aggregate = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(aggregates));
        aggregate->children.push_back(std::move(seed.plan)); aggregate->ResolveOperatorTypes();
        summary_body = native_plan(std::move(aggregate),bounds_columns);
    });
    const auto summary_bindings = summary_body.root->GetColumnBindings();
    remember_range(summary,std::move(summary_body),{summary_input},summary_bindings);
    auto summary_node = std::make_unique<p::RangeSummaryNode>(summary,summary_spec);
    freeze_computation(*summary_node); draft.add_node(std::move(summary_node));
    auto gather = range_description({summary_ref},bounds_columns,draft,false);
    const p::OutputRef gather_ref{gather.id,0};
    p::ExchangeSpec gather_spec; gather_spec.mode = p::ExchangeMode::Gather; gather_spec.buckets = 1;
    draft.add_node(std::make_unique<p::ExchangeNode>(gather,gather_spec));
    auto merged_columns = bounds_columns;
    for (auto &column : merged_columns) column.value = allocate_id<p::ValueId>(next_value);
    auto bounds = range_description({gather_ref},merged_columns,draft,true);
    bounds.inputs[0].domain = p::ConsumptionDomain::Complete;
    const p::OutputRef bounds_ref{bounds.id,0};
    auto low_key = selected; low_key.value = {gather_ref,0,bounds_columns[0].value};
    auto high_key = selected; high_key.value = {gather_ref,1,bounds_columns[1].value};
    p::BoundsSpec bounds_spec{bounds_id,{low_key,high_key},buckets,p::BoundsAlgorithm::MergedExtremaV1};
    auto bounds_input = range_input(0,gather_ref,draft);
    auto bounds_query = connection->TableFunction(native_source_function(bounds_input.proxy.port))->GetQueryNode();
    NativeLogicalPlan bounds_body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto seed = binder->Bind(*bounds_query); seed.plan->ResolveOperatorTypes();
        const auto bindings = seed.plan->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> aggregates;
        d::FunctionBinder functions(*binder);
        for (const auto *name : {"min","max"}) {
            auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection->context,
                d::QualifiedName("system","main",d::Identifier(name)));
            auto function = entry.functions.GetFunctionByArguments(*connection->context,{key_type});
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,bindings[name == std::string("min") ? 0 : 1]));
            aggregates.push_back(functions.BindAggregateFunction(std::move(function),std::move(arguments)));
        }
        auto aggregate = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(aggregates));
        aggregate->children.push_back(std::move(seed.plan)); aggregate->ResolveOperatorTypes();
        bounds_body = native_plan(std::move(aggregate),bounds_columns);
    });
    const auto bounds_bindings = bounds_body.root->GetColumnBindings();
    remember_range(bounds,std::move(bounds_body),{bounds_input},bounds_bindings);
    auto bounds_node = std::make_unique<p::RangeBoundsNode>(bounds,bounds_spec);
    freeze_computation(*bounds_node); draft.add_node(std::move(bounds_node));
    auto broadcast = range_description({bounds_ref},merged_columns,draft,false);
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
    register_native_range_bucket(*connection,key_type);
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
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,left_bindings[key.ordinal]));
        for (size_t i = 0; i < 2; ++i)
            arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,right_bindings[i]));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(buckets)));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(descending)));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(nulls_first)));
        fields.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(native_range_bucket_function(key_type)),std::move(arguments),nullptr));
        auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
        projection->children.push_back(d::make_uniq<d::LogicalCrossProduct>(std::move(left.plan),std::move(right.plan)));
        projection->ResolveOperatorTypes(); route_body = native_plan(std::move(projection),route_columns);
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
    p::SortKeys full_order;
    for (const auto &item : original_order.orders) {
        const auto value = value_ref(*item.expression,*op.children.front(),data_ref,draft);
        full_order.push_back({{exchange_ref,value.ordinal,value.value},item.type==d::OrderType::DESCENDING,
            item.null_order==d::OrderByNullType::NULLS_FIRST,comparison(item.expression->GetReturnType())});
    }
    p::OrderSpec sort_spec{full_order,p::OrderScope::PartitionLocal};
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
        for (const auto &item : original_order.orders) {
            const auto value = value_ref(*item.expression,*op.children.front(),data_ref,draft);
            orders.emplace_back(item.type,item.null_order,d::make_uniq<d::BoundColumnRefExpression>(item.expression->GetReturnType(),bindings[value.ordinal]));
        }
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
    semantic_order[result] = remap_order(full_order,result,business_columns);
    return result;
}
