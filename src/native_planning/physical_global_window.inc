// Included inside NativePlanningSession::Impl. A whole-partition window over
// a combinable aggregate is an ordinary distributed aggregate plus a replicated
// scalar result. No aggregate buffer or Window kernel is implemented here.
std::optional<p::OutputRef> build_global_aggregate_window(d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    if (!state_aggregates || op.type != d::LogicalOperatorType::LOGICAL_WINDOW ||
        op.children.size() != 1 || op.expressions.empty()) return {};
    for (const auto &expression : op.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_WINDOW) return {};
        const auto &window = expression->Cast<d::BoundWindowExpression>();
        const bool whole_end=window.WindowEnd()==d::WindowBoundary::UNBOUNDED_FOLLOWING ||
            (window.OrderBy().empty() && (window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_RANGE ||
                window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_GROUPS));
        if (!window.AggregateFunction() || window.WindowFunction() || !window.Partitions().empty() ||
            window.WindowStart() != d::WindowBoundary::UNBOUNDED_PRECEDING || !whole_end ||
            window.WindowExclude() != d::WindowExcludeMode::NO_OTHER || window.Distinct() ||
            !window.ArgOrders().empty() || window.IgnoreNulls() ||
            (!window.OrderBy().empty() && window.AggregateFunction()->GetOrderDependent() == d::AggregateOrderDependent::ORDER_DEPENDENT)) return {};
        for(const auto &key:window.OrderBy())
            if(key.expression->CanThrow() || key.expression->IsVolatile() || !key.expression->IsConsistent())return {};
        for (const auto &argument : window.GetChildren())
            if (argument->CanThrow() || argument->IsVolatile() || !argument->IsConsistent()) return {};
        if (window.Filter() && (window.Filter()->CanThrow() || window.Filter()->IsVolatile() ||
            !window.Filter()->IsConsistent())) return {};
    }
    d::unique_ptr<d::LogicalAggregate> aggregate;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::vector<d::unique_ptr<d::Expression>> calls;
        for (const auto &expression : op.expressions) {
            const auto &window = expression->Cast<d::BoundWindowExpression>();
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &argument : window.GetChildren()) arguments.push_back(argument->Copy());
            calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*window.AggregateFunction(),
                std::move(arguments),window.Filter() ? window.Filter()->Copy() : nullptr,
                window.BindInfo() ? window.BindInfo()->Copy() : nullptr,d::AggregateType::NON_DISTINCT));
        }
        aggregate = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(calls));
        aggregate->children.push_back(op.children[0]->Copy(*connection->context));
        aggregate->ResolveOperatorTypes();
    });
    if (!native_physical::state_aggregate_eligible(*aggregate)) return {};
    const auto width = op.children[0]->types.size();
    require(aggregate->types.size() == op.expressions.size(),"global aggregate Window result width differs");
    for (size_t i = 0; i < aggregate->types.size(); ++i)
        require(aggregate->types[i].EqualsIncludingCollation(op.types[width+i]),
            "global aggregate Window changed its native result type");
    auto child_path = path; child_path.push_back(0);
    const auto data = build(*op.children[0],draft,std::move(child_path));
    const auto scalar = build_state_aggregate(*aggregate,draft,path,data);
    require(bool(scalar),"eligible global aggregate Window lost its state phases");
    // Both branches reference this one evaluated producer, including volatile
    // input projections. Pure proxies prevent reinterpreting it as new work.
    const auto left = range_input(0,data,draft), right = range_input(1,*scalar,draft);
    auto left_query = connection->TableFunction(native_source_function(left.proxy.port))->GetQueryNode();
    auto right_query = connection->TableFunction(native_source_function(right.proxy.port))->GetQueryNode();
    d::unique_ptr<d::LogicalOperator> cross;
    d::TableIndex projection_index;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto left_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto right_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto a = left_binder->Bind(*left_query), b = right_binder->Bind(*right_query);
        cross = d::LogicalCrossProduct::Create(std::move(a.plan),std::move(b.plan));
        cross->ResolveOperatorTypes(); projection_index = binder->GenerateTableIndex();
    });
    const auto joined = extended(*cross,{data,*scalar},draft,path);
    d::unique_ptr<d::LogicalOperator> projection;
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings = cross->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i = 0; i < op.types.size(); ++i)
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(op.types[i],bindings.at(i)));
        projection = d::make_uniq<d::LogicalProjection>(projection_index,std::move(fields));
        projection->children.push_back(cross->Copy(*connection->context)); projection->ResolveOperatorTypes();
    });
    const auto result = local(*projection,joined,draft,path);
    semantic_order[result] = {}; // Window ORDER BY does not promise result ordering.
    return result;
}

std::optional<p::OutputRef> build_global_rank_window(d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    if(op.children.size()!=1 || op.expressions.empty() || op.children[0]->types.empty() ||
        op.children[0]->types.size()>9996 || op.types.size()>10000)return {};
    std::vector<NativeRankFunction> functions;
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() ||
            w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER || w.StartExpr() || w.EndExpr())return {};
        NativeRankFunction f;std::string name;
        switch(w.WindowFunction()->window_enum) {
        case d::ExpressionType::WINDOW_ROW_NUMBER:f.kind=NativeRankKind::RowNumber;name="row_number";break;
        case d::ExpressionType::WINDOW_RANK:f.kind=NativeRankKind::Rank;name="rank";break;
        case d::ExpressionType::WINDOW_RANK_DENSE:f.kind=NativeRankKind::DenseRank;name="dense_rank";break;
        case d::ExpressionType::WINDOW_PERCENT_RANK:f.kind=NativeRankKind::PercentRank;name="percent_rank";break;
        case d::ExpressionType::WINDOW_CUME_DIST:f.kind=NativeRankKind::CumeDist;name="cume_dist";break;
        case d::ExpressionType::WINDOW_NTILE:f.kind=NativeRankKind::Ntile;name="ntile";break;
        default:return {};
        }
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name)return {};
        if(w.GetReturnType()!=((f.kind==NativeRankKind::PercentRank || f.kind==NativeRankKind::CumeDist)?d::LogicalType::DOUBLE:d::LogicalType::BIGINT))return {};
        if(f.kind==NativeRankKind::Ntile) {
            if(w.GetChildren().size()!=1 || w.GetChildren()[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)return {};
            const auto &v=w.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
            if(v.IsNull() || v.type()!=d::LogicalType::BIGINT || v.GetValue<int64_t>()<=0)return {};
            f.tiles=uint64_t(v.GetValue<int64_t>());
        } else if(!w.GetChildren().empty())return {};
        if(first) {
            if(first->OrderBy().size()!=w.OrderBy().size())return {};
            for(size_t i=0;i<w.OrderBy().size();++i)if(!first->OrderBy()[i].Equals(w.OrderBy()[i]))return {};
        } else first=&w;
        functions.push_back(f);
    }
    for(const auto &key:first->OrderBy())if(key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    if(!first->OrderBy().empty() && (!range_sort || !native_range_type(first->OrderBy()[0].expression->GetReturnType())))return {};
    auto child_path=path;child_path.push_back(0);auto data=build(*op.children[0],draft,std::move(child_path));
    if(!first->OrderBy().empty()) {
        d::unique_ptr<d::LogicalOperator> ordered;
        connection->context->RunFunctionInTransaction([&]{
            d::vector<d::BoundOrderByNode> keys;for(const auto &key:first->OrderBy())keys.push_back(key.Copy());
            ordered=d::make_uniq<d::LogicalOrder>(std::move(keys));ordered->children.push_back(op.children[0]->Copy(*connection->context));ordered->ResolveOperatorTypes();
        });
        const auto ranged=build_range_sort(*ordered,draft,path,data);
        require(bool(ranged),"eligible GlobalRank lost Range sorting");data=*ranged;
    }
    const auto source_columns=draft.plan().output(data).columns;
    const auto m=static_cast<uint32_t>(source_columns.size());
    p::SortKeys order;
    for(const auto &key:first->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto hidden=[&](p::Columns cols,size_t count,const char *prefix){
        for(size_t i=0;i<count;++i)cols.push_back({allocate_id<p::ValueId>(next_value),std::string(prefix)+std::to_string(i),d::LogicalType::BIGINT,false,p::ValueRole::Business,comparison(d::LogicalType::BIGINT)});
        return cols;
    };
    const auto phase=[&](p::GlobalRankPhase role,const std::vector<p::OutputRef> &parents,p::Columns cols) {
        auto description=range_description(parents,std::move(cols),draft,true);
        description.logical.reason="proven distributed global ranking phase";
        description.inputs[0].domain=role==p::GlobalRankPhase::Prefix?p::ConsumptionDomain::Complete:p::ConsumptionDomain::PerPartition;
        if(role==p::GlobalRankPhase::Apply){description.inputs[1].kind=p::InputKind::Metadata;description.inputs[1].domain=p::ConsumptionDomain::ReplicatedBuild;}
        p::GlobalRankSpec spec;spec.role=role;spec.computation=description.regions[0];spec.data_columns=m;
        // Metadata phases retain ordering identity without claiming metadata uses those slots.
        if(role!=p::GlobalRankPhase::Prefix)spec.order=remap_order(order,parents[0],draft.plan().output(parents[0]).columns);
        NativeRankContract contract;contract.role=static_cast<NativeRankRole>(role);contract.data_columns=m;
        if(role!=p::GlobalRankPhase::Prefix)for(const auto &key:order){contract.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});contract.key_types.push_back(key.comparison.domain);}
        for(const auto &f:functions){spec.functions.push_back({unsigned(f.kind),f.tiles});contract.functions.push_back(f);}
        std::vector<NativeRegionInput> inputs;std::vector<NativeFragmentSource> sources;
        for(size_t i=0;i<parents.size();++i){inputs.push_back(range_input(uint32_t(i),parents[i],draft));sources.push_back(inputs.back().proxy);}
        contract.data_port=sources[0].port;if(role==p::GlobalRankPhase::Apply)contract.metadata_port=sources[1].port;
        auto body=native_rank_plan(*connection,contract,sources);const auto bindings=body.root->GetColumnBindings();
        remember_range(description,std::move(body),std::move(inputs),role==p::GlobalRankPhase::Apply?op.GetColumnBindings():bindings);
        const p::OutputRef result{description.id,0};auto node=std::make_unique<p::GlobalRankNode>(description,std::move(spec));freeze_computation(*node);draft.add_node(std::move(node));return result;
    };
    const auto local=phase(p::GlobalRankPhase::Local,{data},hidden(source_columns,4,"__rank_local_"));
    const auto count=phase(p::GlobalRankPhase::Count,{local},hidden({},3,"__rank_count_"));
    const auto exchange=[&](p::OutputRef parent,p::ExchangeMode mode){
        auto desc=range_description({parent},draft.plan().output(parent).columns,draft,false);const p::OutputRef ref{desc.id,0};
        p::ExchangeSpec s;s.mode=mode;s.buckets=1;draft.add_node(std::make_unique<p::ExchangeNode>(std::move(desc),s));return ref;
    };
    const auto prefix=phase(p::GlobalRankPhase::Prefix,{exchange(count,p::ExchangeMode::Gather)},hidden({},4,"__rank_prefix_"));
    auto output=source_columns;
    for(size_t i=m;i<op.types.size();++i)output.push_back({allocate_id<p::ValueId>(next_value),"__rank_result_"+std::to_string(i),op.types[i],true,p::ValueRole::Business,comparison(op.types[i])});
    const auto result=phase(p::GlobalRankPhase::Apply,{local,exchange(prefix,p::ExchangeMode::Broadcast)},std::move(output));
    semantic_order[result]={};return result;
}
