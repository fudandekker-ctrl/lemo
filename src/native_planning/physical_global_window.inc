// Included inside NativePlanningSession::Impl. A whole-partition window over
// a combinable aggregate is an ordinary distributed aggregate plus a replicated
// scalar result. No aggregate buffer or Window kernel is implemented here.
// Coordinates are one-based rows or dense peer groups. Offset arithmetic is
// widened before clamping; only valid source coordinates become BIGINT keys.
struct WindowCoordinateOffset {
    bool peers; int64_t delta;
    const d::Expression *expression=nullptr;
    bool preceding=false,range=false;
};
static std::optional<WindowCoordinateOffset> window_coordinate_offset(d::WindowBoundary boundary,
        const d::Expression *expression) {
    using B = d::WindowBoundary;
    if (boundary == B::CURRENT_ROW_ROWS) return WindowCoordinateOffset{false,0};
    if (boundary == B::CURRENT_ROW_GROUPS || boundary == B::CURRENT_ROW_RANGE)
        return WindowCoordinateOffset{true,0};
    const bool groups = boundary == B::EXPR_PRECEDING_GROUPS || boundary == B::EXPR_FOLLOWING_GROUPS;
    const bool before = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_PRECEDING_GROUPS;
    const bool range=boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE;
    if(range) {
        if(!expression || expression->IsVolatile() || !expression->IsConsistent())return {};
        return WindowCoordinateOffset{true,0,expression,false,true};
    }
    if ((!groups && boundary != B::EXPR_PRECEDING_ROWS && boundary != B::EXPR_FOLLOWING_ROWS) ||
        !expression || expression->GetReturnType()!=d::LogicalType::BIGINT ||
        expression->CanThrow() || expression->IsVolatile() || !expression->IsConsistent())return {};
    if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)
        return WindowCoordinateOffset{groups,0,expression,before,false};
    const auto &value = expression->Cast<d::BoundConstantExpression>().GetValue();
    if (value.IsNull() || value.GetValue<int64_t>() < 0)
        return WindowCoordinateOffset{groups,0,expression,before,false};
    const auto offset = value.GetValue<int64_t>();
    return WindowCoordinateOffset{groups,before ? -offset : offset};
}
std::string window_shifted_coordinate(const std::string &coordinate, int64_t delta) {
    return "(CAST(" + coordinate + " AS HUGEINT) + (" + std::to_string(delta) + "::HUGEINT))";
}
// Keep boundary validation in a native singleton Window. Its count is used by
// the coordinate expression, so validation is not an unused side computation.
p::OutputRef append_window_frame_guard(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        const d::BoundWindowExpression &w,size_t row,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);
    auto count=bind_rewrite_query("SELECT count(*) OVER () FROM "+rewrite_scan(input,"d"));
    auto *node=count.root.get();
    while(node->type!=d::LogicalOperatorType::LOGICAL_WINDOW) {
        require(node->children.size()==1,"frame guard lost native COUNT binding");node=node->children[0].get();
    }
    const auto &bound_count=node->expressions[0]->Cast<d::BoundWindowExpression>();
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings();
        auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
        auto copy=w.Copy();auto &guard=copy->Cast<d::BoundWindowExpression>();
        guard.SetReturnType(d::LogicalType::BIGINT);
        guard.SetExpressionTypeUnsafe(d::ExpressionType::WINDOW_AGGREGATE);
        guard.AggregateFunctionMutable()=d::make_uniq<d::BoundAggregateFunction>(*bound_count.AggregateFunction());
        guard.WindowFunctionMutable().reset();guard.BindInfoMutable()=bound_count.BindInfo()?bound_count.BindInfo()->Copy():nullptr;
        guard.GetChildrenMutable().clear();guard.FilterMutable().reset();guard.ArgOrdersMutable().clear();
        guard.IgnoreNullsMutable()=false;guard.DistinctMutable()=false;
        guard.WindowExcludeMutable()=d::WindowExcludeMode::NO_OTHER;
        d::column_binding_map_t<d::ColumnBinding> replacements;
        for(size_t i=0;i<original.size();++i)replacements.emplace(original[i],bindings[i]);
        window->expressions.push_back(std::move(copy));
        remap_expression_bindings_once(*window,replacements);
        window->expressions[0]->Cast<d::BoundWindowExpression>().PartitionsMutable().push_back(
            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[row]));
        window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
    });
    return build_rewrite(std::move(body),{input},draft,path);
}

// Return the original columns plus one target row/peer coordinate. RANGE uses
// an ordered source/request merge: MAX prefix or MIN suffix finds the nearest
// inclusive coordinate without an all-pairs join or payload-frame replication.
p::OutputRef window_coordinate_requests(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        const d::BoundWindowExpression &w,const WindowCoordinateOffset &bound,bool begin,size_t row,size_t coordinate,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto width=draft.plan().output(data).columns.size();
    const auto guarded=append_window_frame_guard(data,original,w,row,draft,path);
    d::vector<d::unique_ptr<d::Expression>> expression;expression.push_back(bound.expression->Copy());
    const auto materialized=append_rewrite_values(guarded,original,std::move(expression),draft,path);
    auto input=range_input(0,materialized,draft);
    const auto valid=rewrite_field(input,width,"d")+" BETWEEN 0 AND 1";
    if(!bound.range) {
        const auto offset="CAST("+rewrite_field(input,width+1,"d")+" AS HUGEINT)";
        const auto target="CAST("+rewrite_field(input,coordinate,"d")+" AS HUGEINT)"+(bound.preceding?"-":"+")+
            (bound.peers?"coalesce("+offset+",0::HUGEINT)":offset);
        std::string sql="SELECT ";for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(input,i,"d");}
        return build_rewrite_query(sql+",CASE WHEN "+valid+" THEN "+target+" ELSE NULL::HUGEINT END AS target FROM "+
            rewrite_scan(input,"d"),{input},draft,path);
    }
    require(w.OrderBy().size()==1,"RANGE coordinate lost its order key");
    const auto &key=w.OrderBy()[0];
    const auto bindings=original;
    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"RANGE coordinate key is not materialized");
    const auto binding=key.expression->Cast<d::BoundColumnRefExpression>().Binding();
    const auto found=std::find(bindings.begin(),bindings.end(),binding);
    require(found!=bindings.end(),"RANGE coordinate key lost its input identity");
    const auto ordinal=static_cast<size_t>(found-bindings.begin());
    const auto events=build_rewrite_query("SELECT "+rewrite_field(input,ordinal,"d")+" AS key,"+
        rewrite_field(input,coordinate,"d")+" AS coordinate,NULL::BIGINT AS request,0::BIGINT AS kind FROM "+rewrite_scan(input,"d")+
        " UNION ALL SELECT CASE WHEN "+valid+" THEN coalesce("+rewrite_field(input,width+1,"d")+","+
        rewrite_field(input,ordinal,"d")+") ELSE NULL END AS key,NULL::BIGINT AS coordinate,"+
        rewrite_field(input,row,"d")+" AS request,1::BIGINT AS kind FROM "+rewrite_scan(input,"d"),{input},draft,path);
    auto stream=range_input(0,events,draft);
    const auto ordering=rewrite_field(stream,0,"e")+(key.type==d::OrderType::DESCENDING?" DESC":" ASC")+
        (key.null_order==d::OrderByNullType::NULLS_FIRST?" NULLS FIRST":" NULLS LAST")+","+
        rewrite_field(stream,3,"e")+(begin?" DESC":" ASC");
    const auto scan=build_rewrite_query("SELECT "+rewrite_field(stream,2,"e")+" AS request,"+
        (begin?"min(":"max(")+rewrite_field(stream,1,"e")+") OVER (ORDER BY "+ordering+
        (begin?" ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING":" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")+
        ") AS target FROM "+rewrite_scan(stream,"e"),{stream},draft,path);
    auto scanned=range_input(0,scan,draft);
    const auto targets=build_rewrite_query("SELECT * FROM "+rewrite_scan(scanned,"s")+" WHERE "+
        rewrite_field(scanned,0,"s")+" IS NOT NULL",{scanned},draft,path);
    auto left=range_input(0,data,draft),right=range_input(1,targets,draft);
    return build_rewrite_query("SELECT l.*,"+rewrite_field(right,1,"r")+" AS target FROM "+rewrite_scan(left,"l")+
        " LEFT JOIN "+rewrite_scan(right,"r")+" ON "+rewrite_field(left,row,"l")+"="+rewrite_field(right,0,"r"),{left,right},draft,path);
}

d::unique_ptr<d::LogicalAggregate> select_global_aggregate_window(const d::LogicalOperator &op) {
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
    return aggregate;
}

p::OutputRef build_global_aggregate_window(d::LogicalOperator &op, d::LogicalAggregate &aggregate,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    auto child_path = path; child_path.push_back(0);
    const auto data = build(*op.children[0],draft,std::move(child_path));
    auto context = aggregate_build_context();
    const auto scalar = native_physical::build_aggregate_state_phases(context, aggregate, draft, path, data);
    // Both branches reference this one evaluated producer, including volatile
    // input projections. Pure proxies prevent reinterpreting it as new work.
    const auto left = range_input(0,data,draft), right = range_input(1,scalar,draft);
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
    const auto joined = extended(*cross,{data,scalar},draft,path);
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

struct GlobalRankSelection {
    const d::BoundWindowExpression *window;
    std::vector<NativeRankFunction> functions;
};

std::optional<GlobalRankSelection> select_global_rank_window(const d::LogicalOperator &op) const {
    if(op.children.size()!=1 || op.expressions.empty() || op.children[0]->types.empty() ||
        op.children[0]->types.size()>9996 || op.types.size()>10000)return {};
    std::vector<NativeRankFunction> functions;
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() ||
            w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            ((w.StartExpr() && (w.StartExpr()->CanThrow() || w.StartExpr()->IsVolatile() || !w.StartExpr()->IsConsistent())) ||
             (w.EndExpr() && (w.EndExpr()->CanThrow() || w.EndExpr()->IsVolatile() || !w.EndExpr()->IsConsistent()))))return {};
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
    return GlobalRankSelection{first, std::move(functions)};
}

p::OutputRef build_global_rank_window(d::LogicalOperator &op, const GlobalRankSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);auto data=build(*op.children[0],draft,std::move(child_path));
    // The specialized global path must consume the same proven local candidates
    // as an ordinary Window, before exchanging and assigning global ranks.
    const auto candidate=window_limits.find(&op);
    if(candidate!=window_limits.end())data=window_candidates(op,data,draft,path,candidate->second);
    if(!window.OrderBy().empty()) {
        d::unique_ptr<d::LogicalOperator> ordered;
        connection->context->RunFunctionInTransaction([&]{
            d::vector<d::BoundOrderByNode> keys;for(const auto &key:window.OrderBy())keys.push_back(key.Copy());
            ordered=d::make_uniq<d::LogicalOrder>(std::move(keys));ordered->children.push_back(op.children[0]->Copy(*connection->context));ordered->ResolveOperatorTypes();
        });
        const auto ranged=build_range_sort(*ordered,draft,path,data);
        require(bool(ranged),"eligible GlobalRank lost Range sorting");data=*ranged;
    }
    const auto source_columns=draft.plan().output(data).columns;
    const auto m=static_cast<uint32_t>(source_columns.size());
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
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
        if(role!=p::GlobalRankPhase::Prefix)for(const auto &key:spec.order){contract.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});contract.key_types.push_back(key.comparison.domain);}
        for(const auto &f:selection.functions){spec.functions.push_back({unsigned(f.kind),f.tiles});contract.functions.push_back(f);}
        std::vector<NativeRegionInput> inputs;std::vector<NativeFragmentSource> sources;
        for(size_t i=0;i<parents.size();++i){inputs.push_back(range_input(uint32_t(i),parents[i],draft));sources.push_back(inputs.back().proxy);}
        contract.data_port=sources[0].port;if(role==p::GlobalRankPhase::Apply)contract.metadata_port=sources[1].port;
        auto body=native_rank_plan(*connection,contract,sources);const auto bindings=body.root->GetColumnBindings();
        remember_range(description,std::move(body),std::move(inputs),role==p::GlobalRankPhase::Apply?op.GetColumnBindings():bindings);
        const p::OutputRef result{description.id,0};auto node=std::make_unique<p::GlobalRankNode>(description,std::move(spec));freeze_computation(*node);draft.add_node(std::move(node));return result;
    };
    const auto local=phase(p::GlobalRankPhase::Local,{data},hidden(source_columns,4,"__rank_local_"));
    const auto count=phase(p::GlobalRankPhase::Count,{local},hidden({},3,"__rank_count_"));
    const auto prefix=phase(p::GlobalRankPhase::Prefix,{count},hidden({},4,"__rank_prefix_"));
    auto output=source_columns;
    for(size_t i=m;i<op.types.size();++i)output.push_back({allocate_id<p::ValueId>(next_value),"__rank_result_"+std::to_string(i),op.types[i],false,p::ValueRole::Business,comparison(op.types[i])});
    const auto result=phase(p::GlobalRankPhase::Apply,{local,prefix},std::move(output));
    semantic_order[result]={};return result;
}

// Bounded frames use overlapping, complete logical owner partitions.
struct BoundedWindowSelection {
    const d::BoundWindowExpression *window;
    uint64_t preceding, following;
    bool peer_space, range_space, dynamic;
    std::vector<const d::Expression *> before_offsets, after_offsets;
};

std::optional<BoundedWindowSelection> select_global_bounded_window(const d::LogicalOperator &op) const {
    if(buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9980)return {};
    uint64_t preceding=0,following=0;
    bool peer_space=false,range_space=false,dynamic=false,navigation_call=false;
    std::vector<const d::Expression *> before_offsets,after_offsets;
    const d::BoundWindowExpression *first=nullptr;
    const auto constant=[](const d::Expression *e)->std::optional<int64_t> {
        if(!e || e->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT ||
            e->GetReturnType()!=d::LogicalType::BIGINT)return {};
        const auto &v=e->Cast<d::BoundConstantExpression>().GetValue();
        if(v.IsNull())return {};return v.GetValue<int64_t>();
    };
    const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
    using B=d::WindowBoundary;
    const auto frame=[&](B boundary,const d::Expression *offset) {
        if(boundary==B::CURRENT_ROW_ROWS)return true;
        if(boundary==B::CURRENT_ROW_GROUPS || boundary==B::CURRENT_ROW_RANGE){peer_space=true;return true;}
        if(boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE) {
            range_space=true;peer_space=true;
            return offset && !offset->IsVolatile() && offset->IsConsistent();
        }
        if(boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS)peer_space=true;
        else if(boundary!=B::EXPR_PRECEDING_ROWS && boundary!=B::EXPR_FOLLOWING_ROWS)return false;
        auto n=constant(offset);
        if(!n) {
            if(!offset || offset->GetReturnType()!=d::LogicalType::BIGINT || !safe(*offset))return false;
            dynamic=true;
            auto &offsets=(boundary==B::EXPR_PRECEDING_ROWS || boundary==B::EXPR_PRECEDING_GROUPS)?before_offsets:after_offsets;
            offsets.push_back(offset);return true;
        }
        if(*n<0)return false;
        auto &extent=(boundary==B::EXPR_PRECEDING_ROWS || boundary==B::EXPR_PRECEDING_GROUPS)?preceding:following;
        extent=std::max(extent,uint64_t(*n));return true;
    };
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.Partitions().empty() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            (w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER && w.WindowExclude()!=d::WindowExcludeMode::CURRENT_ROW &&
                w.WindowExclude()!=d::WindowExcludeMode::GROUP && w.WindowExclude()!=d::WindowExcludeMode::TIES))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        const auto &function=w.WindowFunction();
        const bool navigation=function && (function->window_enum==d::ExpressionType::WINDOW_LEAD ||
            function->window_enum==d::ExpressionType::WINDOW_LAG);
        // Ranking needs the complete partition even with a finite frame.
        const bool frame_value=function && (function->window_enum==d::ExpressionType::WINDOW_FIRST_VALUE ||
            function->window_enum==d::ExpressionType::WINDOW_LAST_VALUE ||
            function->window_enum==d::ExpressionType::WINDOW_NTH_VALUE);
        if(!w.AggregateFunction() && !navigation && !frame_value)return {};
        if(navigation) {
            navigation_call=true;
            auto offset=w.GetChildren().size()>1?constant(w.GetChildren()[1].get()):std::optional<int64_t>(1);
            if(!offset || *offset==INT64_MIN)return {};
            const bool before=(function->window_enum==d::ExpressionType::WINDOW_LAG)==(*offset>=0);
            auto &extent=before?preceding:following;
            extent=std::max(extent,uint64_t(*offset<0?-*offset:*offset));
        } else if(!frame(w.WindowStart(),w.StartExpr().get()) || !frame(w.WindowEnd(),w.EndExpr().get()))return {};
    }
    if(range_space || dynamic) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip)return {};
    }
    // Navigation ignores the SQL frame; a value-domain halo cannot prove its
    // row-distance requirements. Mixed groups retain their complete domain.
    if(range_space && (first->OrderBy().size()!=1 || navigation_call))return {};
    // Expressions have already been materialized by Window key preparation.
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    if(!peer_space && first->WindowExclude()!=d::WindowExcludeMode::NO_OTHER &&
        first->WindowExclude()!=d::WindowExcludeMode::CURRENT_ROW)return {};
    return BoundedWindowSelection{first, preceding, following, peer_space, range_space, dynamic,
        std::move(before_offsets), std::move(after_offsets)};
}

// Evaluate each complete overlapping frame, then filter to the owner rows.
p::OutputRef build_global_bounded_window(d::LogicalOperator &op, const BoundedWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);
    auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();
    auto numbered=selection.peer_space?rewrite_peer_numbers(data,order,draft,path):rewrite_row_numbers(data,order,true,draft,path);
    // Boundary expressions are native bound expressions (RANGE already includes
    // the typed ORDER +/- offset). Materialize once for the owner envelope.
    d::vector<d::unique_ptr<d::Expression>> offsets;
    if(selection.range_space) {
        offsets.push_back(window.StartExpr()?window.StartExpr()->Copy():window.OrderBy()[0].expression->Copy());
        offsets.push_back(window.EndExpr()?window.EndExpr()->Copy():window.OrderBy()[0].expression->Copy());
    } else {
        for(const auto *e:selection.before_offsets)offsets.push_back(e->Copy());
        for(const auto *e:selection.after_offsets)offsets.push_back(e->Copy());
    }
    if(!offsets.empty())numbered=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(offsets),draft,path);
    auto source=range_input(0,numbered,draft);
    const auto row=rewrite_field(source,m,"d"),owner=rewrite_field(source,m+1,"d");
    std::string envelope;
    if(selection.range_space) {
        const auto key=rewrite_field(source,order[0].value.ordinal,"d");
        const auto begin=rewrite_field(source,m+2,"d"),end=rewrite_field(source,m+3,"d");
        envelope=",min(least("+key+","+begin+","+end+")) AS range_lo,max(greatest("+key+","+begin+","+end+
            ")) AS range_hi,count(*) FILTER (WHERE "+key+" IS NULL)>0 AS null_peer";
    } else if(selection.dynamic) {
        const auto extent=[&](bool before) {
            std::string result=std::to_string(before?selection.preceding:selection.following)+"::HUGEINT";
            const auto &list=before?selection.before_offsets:selection.after_offsets;
            for(size_t i=0;i<list.size();++i)result="greatest("+result+",CAST("+
                rewrite_field(source,m+2+(before?0:selection.before_offsets.size())+i,"d")+" AS HUGEINT))";
            return "max("+result+")";
        };
        envelope=","+extent(true)+" AS preceding,"+extent(false)+" AS following";
    }
    const auto summaries=build_rewrite_query("SELECT "+owner+" AS owner,min("+row+") AS lo,max("+row+
        ") AS hi"+envelope+" FROM "+rewrite_scan(source,"d")+" GROUP BY "+owner,{source},draft,path);
    auto bounds=range_input(1,summaries,draft);
    const auto lo=rewrite_field(bounds,1,"b"),hi=rewrite_field(bounds,2,"b");
    std::string select="SELECT ";
    for(size_t i=0;i<m;++i){if(i)select+=',';select+=rewrite_field(source,i,"d")+" AS c"+std::to_string(i);}
    select+=","+row+" AS rid,"+rewrite_field(bounds,0,"b")+" AS owner,"+lo+" AS lo,"+hi+" AS hi";
    std::string overlap;
    if(selection.range_space) {
        const auto key=rewrite_field(source,order[0].value.ordinal,"d");
        overlap="("+key+" BETWEEN "+rewrite_field(bounds,3,"b")+" AND "+rewrite_field(bounds,4,"b")+
            " OR ("+key+" IS NULL AND "+rewrite_field(bounds,5,"b")+"))";
    } else {
        overlap="CAST("+row+" AS HUGEINT) BETWEEN CAST("+lo+" AS HUGEINT)-"+
            (selection.dynamic?rewrite_field(bounds,3,"b"):std::to_string(selection.preceding)+"::HUGEINT")+
            " AND CAST("+hi+" AS HUGEINT)+"+
            (selection.dynamic?rewrite_field(bounds,4,"b"):std::to_string(selection.following)+"::HUGEINT");
    }
    // Always retain the owner's original rows, including invalid/NULL offsets:
    // their native Window owns validation and empty/peer-frame semantics.
    const auto expanded=build_rewrite_query(select+" FROM "+rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(bounds,"b")+
        " WHERE ("+row+" BETWEEN "+lo+" AND "+hi+") OR ("+overlap+")",{source,bounds},draft,path);
    auto input=range_input(0,expanded,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
        const auto bindings=body.root->GetColumnBindings(),original=op.children[0]->GetColumnBindings();
        d::column_binding_map_t<d::ColumnBinding> replacements;
        for(size_t i=0;i<m;++i)replacements.emplace(original[i],bindings[i]);
        for(const auto &expression:op.expressions)window->expressions.push_back(expression->Copy());
        remap_expression_bindings_once(*window,replacements);
        for(auto &expression:window->expressions) {
            auto &w=expression->Cast<d::BoundWindowExpression>();
            w.PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            if(!selection.peer_space) {
                w.OrderByMutable().clear();
                w.OrderByMutable().emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_LAST,
                    d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            }
        }
        window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
    });
    const auto evaluated=build_rewrite(std::move(body),{input},draft,path);
    auto result=range_input(0,evaluated,draft);select="SELECT ";
    for(size_t i=0;i<m;++i){if(i)select+=',';select+=rewrite_field(result,i,"w");}
    for(size_t i=0;i<op.expressions.size();++i)select+=","+rewrite_field(result,m+4+i,"w");
    const auto output=build_rewrite_query(select+" FROM "+rewrite_scan(result,"w")+" WHERE "+rewrite_field(result,m,"w")+
        " BETWEEN "+rewrite_field(result,m+2,"w")+" AND "+rewrite_field(result,m+3,"w"),{result},draft,path);
    semantic_order[output]={};return output;
}

p::OutputRef window_empty_aggregate_values(d::LogicalOperator &op,const d::LogicalAggregate &aggregate,
        p::OutputRef data,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto m=op.children[0]->types.size();
    auto input=range_input(0,data,draft);
    auto empty=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d")+" WHERE false");
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=empty.root->GetColumnBindings(),before=op.children[0]->GetColumnBindings();
        auto node=d::make_uniq<d::LogicalAggregate>(rewrite_table_index(*empty.root),
            d::TableIndex(rewrite_table_index(*empty.root).index+1),d::vector<d::unique_ptr<d::Expression>>{});
        for(const auto &call:aggregate.expressions)node->expressions.push_back(call->Copy());
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(before[i],bindings[i]);
        replace.VisitOperatorBindings(*node);node->children.push_back(std::move(empty.root));
        node->ResolveOperatorTypes();empty.root=std::move(node);
    });
    return build_rewrite(std::move(empty),{input},draft,path);
}

// DuckDB combine(source,target) appends source into target. Keep concatenation
// explicit so both scan directions preserve the original coordinate order.
std::string window_state_concat(const std::string &left,const std::string &right) {
    return "combine("+right+","+left+")";
}
p::OutputRef window_state_scan(p::OutputRef leaves,size_t n,bool suffix,bool finalize_values,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    // Merge owner summaries in coordinate order. Native ordered combine owns
    // the local sort and state lifecycle; never merge order-sensitive partial
    // owner states in arbitrary file/hash arrival order.
    auto summary_input=range_input(0,leaves,draft);
    std::string summary_sql="SELECT "+rewrite_field(summary_input,1,"s")+" AS owner";
    for(size_t i=0;i<n;++i)summary_sql+=",combine_aggr("+rewrite_field(summary_input,2+i,"s")+" ORDER BY "+
        rewrite_field(summary_input,0,"s")+" ASC NULLS LAST) AS state_"+std::to_string(i);
    auto summary_body=bind_rewrite_query(summary_sql+" FROM "+rewrite_scan(summary_input,"s")+" GROUP BY "+
        rewrite_field(summary_input,1,"s"));
    const auto &leaf_columns=draft.plan().output(leaves).columns;
    p::Columns summary_columns{leaf_columns[1]};
    p::AggregateSpec summary_spec;summary_spec.buckets=buckets;
    summary_spec.groups={{leaves,1,leaf_columns[1].value}};summary_spec.hash=hash(leaf_columns[1]);
    const auto &leaf_node=dynamic_cast<const p::MergeAggregateNode &>(draft.plan().node(leaves.node));
    summary_spec.states=leaf_node.parameters().states;
    for(size_t i=0;i<n;++i) {
        auto column=leaf_columns[2+i];column.value=allocate_id<p::ValueId>(next_value);
        require(summary_body.root->types[1+i].EqualsIncludingCollation(summary_input.proxy.types[2+i]),
            "ordered state summary changed exact native type");
        summary_columns.push_back(column);summary_spec.states[i].state_columns={column};
    }
    auto summary_description=range_description({leaves},std::move(summary_columns),draft,true);
    summary_description.inputs[0].domain=p::ConsumptionDomain::CoPartitioned;
    summary_spec.computation=summary_description.regions[0];
    const auto summary_bindings=summary_body.root->GetColumnBindings();
    remember_range(summary_description,std::move(summary_body),{summary_input},summary_bindings);
    auto &summary_info=regions.at(summary_description.regions[0].region).info;
    summary_info.aggregate_phase=p::PhysicalNodeKind::MergeAggregate;summary_info.state_signatures=summary_spec.states;
    const p::OutputRef summaries{summary_description.id,0};
    auto summary_node=std::make_unique<p::MergeAggregateNode>(summary_description,std::move(summary_spec));
    freeze_computation(*summary_node);draft.add_node(std::move(summary_node));
    auto leaf=range_input(0,leaves,draft);std::string sql="SELECT d.*";
    const std::string frame=suffix?"ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING":"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(leaf,2+i,"d")+") OVER (PARTITION BY "+
        rewrite_field(leaf,1,"d")+" ORDER BY "+rewrite_field(leaf,0,"d")+" "+frame+") AS local_"+std::to_string(i);
    const auto local=build_rewrite_query(sql+" FROM "+rewrite_scan(leaf,"d"),{leaf},draft,path);
    auto summary=range_input(0,summaries,draft);sql="SELECT "+rewrite_field(summary,0,"s")+" AS owner";
    const std::string prefix=suffix?"ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING":"ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING";
    for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(summary,1+i,"s")+") OVER (ORDER BY "+
        rewrite_field(summary,0,"s")+" "+prefix+") AS prefix_"+std::to_string(i);
    const auto prefixes=build_rewrite_query(sql+" FROM "+rewrite_scan(summary,"s"),{summary},draft,path);
    auto a=range_input(0,local,draft),b=range_input(1,prefixes,draft);sql="SELECT "+rewrite_field(a,0,"a")+" AS coordinate";
    for(size_t i=0;i<n;++i) {
        const auto local_state=rewrite_field(a,2+n+i,"a"),remote_state=rewrite_field(b,1+i,"b");
        const auto combined=suffix?window_state_concat(local_state,remote_state):window_state_concat(remote_state,local_state);
        sql+=","+(finalize_values?"finalize("+combined+")":combined)+" AS value_"+std::to_string(i);
    }
    return build_rewrite_query(sql+" FROM "+rewrite_scan(a,"a")+" CROSS JOIN "+rewrite_scan(b,"b")+
        " WHERE "+rewrite_field(a,1,"a")+"="+rewrite_field(b,0,"b"),{a,b},draft,path);
}

struct CumulativeWindowSelection {
    const d::BoundWindowExpression *window;
    bool suffix;
    WindowCoordinateOffset endpoint;
    d::unique_ptr<d::LogicalAggregate> aggregate;
};

std::optional<CumulativeWindowSelection> select_global_cumulative_window(const d::LogicalOperator &op) {
    if(!state_aggregates || buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    const d::BoundWindowExpression *first=nullptr;bool suffix=false;
    using B=d::WindowBoundary;
    WindowCoordinateOffset endpoint{false,0};
    const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
    d::vector<d::unique_ptr<d::Expression>> calls;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.WindowFunction() || !w.Partitions().empty() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER ||
            (w.WindowStart()==B::UNBOUNDED_PRECEDING && w.StartExpr()) ||
            (w.WindowEnd()==B::UNBOUNDED_FOLLOWING && w.EndExpr()))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        if(w.WindowStart()==B::UNBOUNDED_PRECEDING) {
            const auto boundary=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
            if(!boundary)return {};endpoint=*boundary;
        } else if(w.WindowEnd()==B::UNBOUNDED_FOLLOWING) {
            const auto boundary=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
            if(!boundary)return {};endpoint=*boundary;suffix=true;
        } else return {};
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &arg:w.GetChildren())arguments.push_back(arg->Copy());
        calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*w.AggregateFunction(),std::move(arguments),
            w.Filter()?w.Filter()->Copy():nullptr,w.BindInfo()?w.BindInfo()->Copy():nullptr,d::AggregateType::NON_DISTINCT));
    }
    if(endpoint.expression) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip)return {};
        if(endpoint.range && first->OrderBy().size()!=1)return {};
    }
    auto aggregate = d::make_uniq<d::LogicalAggregate>(d::TableIndex(0),d::TableIndex(1),std::move(calls));
    if(!state_aggregate_eligible(*aggregate))return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return CumulativeWindowSelection{first, suffix, endpoint, std::move(aggregate)};
}

// Scan per-coordinate states within each owner and scan the owner summaries globally.
p::OutputRef build_global_cumulative_window(d::LogicalOperator &op, const CumulativeWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &endpoint = selection.endpoint;
    const auto suffix = selection.suffix;
    const auto peers = endpoint.peers;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selection.window->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size(),n=op.expressions.size();
    const auto numbered=peers?rewrite_peer_numbers(data,order,draft,path):rewrite_row_numbers(data,order,true,draft,path);
    const auto aggregate=[&](bool coordinates) {
        auto input=range_input(0,numbered,draft);
        auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
        connection->context->RunFunctionInTransaction([&] {
            const auto bindings=body.root->GetColumnBindings(),original=op.children[0]->GetColumnBindings();
            const auto index=rewrite_table_index(*body.root);
            auto node=d::make_uniq<d::LogicalAggregate>(index,d::TableIndex(index.index+1),d::vector<d::unique_ptr<d::Expression>>{});
            for(const auto &call:selection.aggregate->expressions)node->expressions.push_back(call->Copy());
            d::column_binding_map_t<d::ColumnBinding> replacements;
            for(size_t i=0;i<m;++i)replacements.emplace(original[i],bindings[i]);
            remap_expression_bindings_once(*node,replacements);
            if(coordinates)node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            node->children.push_back(std::move(body.root));node->ResolveOperatorTypes();body.root=std::move(node);
        });
        const auto output=build_state_aggregate(*body.root,draft,path,numbered,true);
        require(bool(output),"cumulative Window lost native aggregate state capability");return *output;
    };
    const auto leaves=aggregate(true);
    const auto values=window_state_scan(leaves,n,suffix,true,draft,path);
    std::string sql;
    if (endpoint.delta || endpoint.expression) {
        auto requests=numbered;size_t target_column=0;
        if(endpoint.expression) {
            const auto row=peers?m+2:m;
            if(peers)requests=rewrite_row_numbers(requests,order,false,draft,path);
            target_column=draft.plan().output(requests).columns.size();
            requests=window_coordinate_requests(requests,op.children[0]->GetColumnBindings(),*selection.window,endpoint,suffix,row,m,draft,path);
        }
        auto positions=range_input(0,requests,draft);
        const auto extent=build_rewrite_query("SELECT max("+rewrite_field(positions,m,"d")+
            ") AS last FROM "+rewrite_scan(positions,"d"),{positions},draft,path);
        auto last=range_input(1,extent,draft);
        auto shifted=endpoint.expression?"CAST("+rewrite_field(positions,target_column,"d")+" AS HUGEINT)":
            window_shifted_coordinate(rewrite_field(positions,m,"d"),endpoint.delta);
        if(endpoint.range)shifted="coalesce("+shifted+","+(suffix?"CAST("+rewrite_field(last,0,"s")+" AS HUGEINT)+1":"0::HUGEINT")+")";
        const auto target=std::string(suffix?"greatest(":"least(")+shifted+","+
            (suffix?"1::HUGEINT":"CAST("+rewrite_field(last,0,"s")+" AS HUGEINT)")+")";
        std::string request_sql="SELECT ";
        for(size_t i=0;i<m;++i){if(i)request_sql+=',';request_sql+=rewrite_field(positions,i,"d");}
        const auto requested=build_rewrite_query(request_sql+",CASE WHEN "+target+" BETWEEN 1 AND "+
            rewrite_field(last,0,"s")+" THEN CAST("+target+" AS BIGINT) ELSE NULL::BIGINT END AS target FROM "+
            rewrite_scan(positions,"d")+" CROSS JOIN "+rewrite_scan(last,"s"),{positions,last},draft,path);
        // Empty frames must use the native aggregate's empty-input result:
        // COUNT is zero while SUM/MIN/etc. may be NULL. Never infer it by name.
        const auto empty_values=window_empty_aggregate_values(op,*selection.aggregate,data,draft,path);
        auto original=range_input(0,requested,draft),results=range_input(1,values,draft),zero=range_input(2,empty_values,draft);
        sql="SELECT ";
        for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(original,i,"d");}
        for(size_t i=0;i<n;++i)sql+=",CASE WHEN "+rewrite_field(results,0,"v")+" IS NULL THEN "+
            rewrite_field(zero,i,"z")+" ELSE "+rewrite_field(results,i+1,"v")+" END";
        const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(original,"d")+" LEFT JOIN "+
            rewrite_scan(results,"v")+" ON "+rewrite_field(original,m,"d")+"="+rewrite_field(results,0,"v")+
            " CROSS JOIN "+rewrite_scan(zero,"z"),{original,results,zero},draft,path);
        semantic_order[output]={};return output;
    }
    auto original=range_input(0,numbered,draft),results=range_input(1,values,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(original,i,"d");}
    for(size_t i=0;i<n;++i)sql+=","+rewrite_field(results,i+1,"v");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(original,"d")+" JOIN "+rewrite_scan(results,"v")+
        " ON "+rewrite_field(original,m,"d")+"="+rewrite_field(results,0,"v"),{original,results},draft,path);
    semantic_order[output]={};return output;
}

const d::BoundWindowExpression *select_global_dynamic_ntile(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    const auto demand=evaluation.outputs.find(&op);
    const bool complete=demand!=evaluation.outputs.end() &&
        demand->second.kind==native_query_detail::DemandKind::Complete &&
        !demand->second.finite_origin && !demand->second.may_skip;
    // NTILE itself can fail on a later row even when its argument is a safe
    // column reference. Do not validate an unconsumed suffix ahead of LIMIT.
    if(!complete)return {};
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_NTILE ||
            w.WindowFunction()->GetName().GetIdentifierName()!="ntile" || w.AggregateFunction() ||
            !w.Partitions().empty() || w.Filter() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER || w.StartExpr() || w.EndExpr() ||
            w.GetChildren().size()!=1 || w.GetChildren()[0]->GetReturnType()!=d::LogicalType::BIGINT ||
            w.GetReturnType()!=d::LogicalType::BIGINT)return {};
        const auto &arg=*w.GetChildren()[0];
        // A throwing parameter may move only inside a proven complete output
        // domain. Its native expression is still evaluated once on that input;
        // unknown/finite consumers retain the existing closed evaluation path.
        if(arg.IsVolatile() || !arg.IsConsistent())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
    }
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return first;
}

p::OutputRef build_global_dynamic_ntile(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selected.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    auto input=range_input(0,numbered,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(input,m,"d")+") AS n FROM "+rewrite_scan(input,"d"),{input},draft,path);
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();const auto width=draft.plan().output(numbered).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(w.GetChildren()[0]->Copy());
        const auto values=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto source=range_input(0,values,draft);
        auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(source,"d"));
        // Let the original native NTILE validate each row's already evaluated
        // argument in a singleton logical partition. It preserves NULL and the
        // native error for n<=0 without introducing a custom scalar guard.
        connection->context->RunFunctionInTransaction([&] {
            const auto bindings=body.root->GetColumnBindings();
            auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
            auto copy=w.Copy();auto &guard=copy->Cast<d::BoundWindowExpression>();
            guard.GetChildrenMutable()[0]=d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[width]);
            guard.PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            guard.OrderByMutable().clear();window->expressions.push_back(std::move(copy));
            window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
        });
        const auto guarded=build_rewrite(std::move(body),{source},draft,path);
        auto a=range_input(0,guarded,draft),t=range_input(1,total,draft);
        const auto tiles="CAST("+rewrite_field(a,width,"a")+" AS HUGEINT)",count="CAST("+rewrite_field(t,0,"t")+" AS HUGEINT)";
        const auto row="CAST("+rewrite_field(a,m,"a")+" AS HUGEINT)",quotient="("+count+"//"+tiles+")",remainder="("+count+"%"+tiles+")";
        const auto boundary="(("+quotient+"+1)*"+remainder+")";
        const auto value="CASE WHEN "+rewrite_field(a,width+1,"a")+" IS NULL THEN NULL::BIGINT ELSE CAST(CASE WHEN "+tiles+">="+count+
            " THEN "+row+" WHEN "+row+"<="+boundary+" THEN (("+row+"-1)//("+quotient+"+1))+1 ELSE (("+
            row+"-"+boundary+"-1)//"+quotient+")+"+remainder+"+1 END AS BIGINT) END";
        std::string sql="SELECT ";for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(a,i,"a");}
        numbered=build_rewrite_query(sql+","+value+" AS value FROM "+rewrite_scan(a,"a")+" CROSS JOIN "+rewrite_scan(t,"t"),{a,t},draft,path);
    }
    auto result=range_input(0,numbered,draft);std::string sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+1+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
    semantic_order[output]={};return output;
}

p::OutputRef window_frame_rows(d::LogicalOperator &op,p::OutputRef data,const p::SortKeys &order,
        const d::BoundWindowExpression &w,const std::optional<WindowCoordinateOffset> &start,
        const std::optional<WindowCoordinateOffset> &end,bool peers,p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    const auto m=op.children[0]->types.size();
    auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    if(peers) {
        auto source=range_input(0,numbered,draft);std::string ordering;
        for(const auto &key:order){if(!ordering.empty())ordering+=',';
            ordering+=rewrite_field(source,key.value.ordinal,"d")+(key.descending?" DESC":" ASC")+
                (key.nulls_first?" NULLS FIRST":" NULLS LAST");}
        numbered=build_rewrite_query("SELECT d.*,dense_rank() OVER ("+(ordering.empty()?"":"ORDER BY "+ordering)+
            ") AS peer FROM "+rewrite_scan(source,"d"),{source},draft,path);
    }
    std::optional<size_t> start_coordinate,end_coordinate;
    if(start && start->expression) {
        start_coordinate=draft.plan().output(numbered).columns.size();
        numbered=window_coordinate_requests(numbered,op.children[0]->GetColumnBindings(),w,*start,true,m,start->peers?m+1:m,draft,path);
    }
    if(end && end->expression) {
        end_coordinate=draft.plan().output(numbered).columns.size();
        numbered=window_coordinate_requests(numbered,op.children[0]->GetColumnBindings(),w,*end,false,m,end->peers?m+1:m,draft,path);
    }
    auto source=range_input(0,numbered,draft);
    const auto summaries=peers?build_rewrite_query("SELECT "+rewrite_field(source,m+1,"d")+" AS peer,min("+
        rewrite_field(source,m,"d")+") AS lo,max("+rewrite_field(source,m,"d")+") AS hi FROM "+
        rewrite_scan(source,"d")+" GROUP BY "+rewrite_field(source,m+1,"d"),{source},draft,path):numbered;
    auto bounds=range_input(0,summaries,draft);
    const auto totals=build_rewrite_query("SELECT max("+rewrite_field(bounds,peers?2:m,"d")+") AS n"+
        (peers?",max("+rewrite_field(bounds,0,"d")+") AS g":"")+" FROM "+rewrite_scan(bounds,"d"),{bounds},draft,path);
    auto total=range_input(1,totals,draft);
    if(peers)bounds=range_input(2,summaries,draft);
    const auto coordinate=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin,const std::string &base) {
        if(!bound)return std::string("1::HUGEINT");
        const auto field=begin?start_coordinate:end_coordinate;
        auto value=field?"CAST("+rewrite_field(source,*field,"d")+" AS HUGEINT)":window_shifted_coordinate(base,bound->delta);
        if(bound->range)value="coalesce("+value+","+(begin?"CAST("+rewrite_field(total,1,"t")+" AS HUGEINT)+1":"0::HUGEINT")+")";
        return value;
    };
    const auto peer_keys=draft.plan().output(numbered).columns.size();
    // Materialize group lookup keys before the joins so existing HashJoin
    // extraction sees columns, not potentially throwing narrowing casts.
    if(peers) {
        const auto group=rewrite_field(source,m+1,"d"),groups=rewrite_field(total,1,"t");
        const auto key=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin) {
            const auto target=bound && bound->peers?coordinate(bound,begin,group):"1::HUGEINT";
            return "CAST(least(greatest("+target+",1::HUGEINT),CAST("+groups+" AS HUGEINT)) AS BIGINT)";
        };
        numbered=build_rewrite_query("SELECT d.*,"+key(start,true)+" AS start_peer,"+key(end,false)+" AS end_peer FROM "+
            rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(total,"t"),{source,total},draft,path);
        source=range_input(0,numbered,draft);
    }
    const auto n="CAST("+rewrite_field(total,0,"t")+" AS HUGEINT)",row=rewrite_field(source,m,"d");
    const auto frame_bound=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin) {
        if(!bound)return begin?std::string("1::HUGEINT"):n;
        if(!bound->peers)return "least(greatest("+coordinate(bound,begin,row)+","+
            (begin?"1":"0")+"::HUGEINT),"+n+(begin?"+1":"")+")";
        const auto target=coordinate(bound,begin,rewrite_field(source,m+1,"d"));
        const auto groups="CAST("+rewrite_field(total,1,"t")+" AS HUGEINT)";
        return "CASE WHEN "+target+"<1 THEN "+(begin?"1::HUGEINT":"0::HUGEINT")+
            " WHEN "+target+">"+groups+" THEN "+n+(begin?"+1":"")+" ELSE CAST("+
            rewrite_field(bounds,begin?1:2,begin?"b":"e")+" AS HUGEINT) END";
    };
    std::string sql="SELECT ";
    for(size_t i=0;i<=m;++i){if(i)sql+=',';sql+=rewrite_field(source,i,"d");}
    sql+=","+frame_bound(start,true)+" AS lo,"+frame_bound(end,false)+" AS hi,"+
        (peers?rewrite_field(bounds,1,"p"):row)+" AS peer_lo,"+(peers?rewrite_field(bounds,2,"p"):row)+" AS peer_hi FROM "+
        rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(total,"t");
    std::vector<NativeRegionInput> inputs{source,total};
    if(peers) {
        inputs.push_back(bounds);
        // All three aliases borrow the same immutable peer summary producer.
        sql+=" LEFT JOIN "+rewrite_scan(bounds,"p")+" ON "+rewrite_field(source,m+1,"d")+"="+rewrite_field(bounds,0,"p")+
            " LEFT JOIN "+rewrite_scan(bounds,"b")+" ON "+rewrite_field(source,peer_keys,"d")+"="+rewrite_field(bounds,0,"b")+
            " LEFT JOIN "+rewrite_scan(bounds,"e")+" ON "+rewrite_field(source,peer_keys+1,"d")+"="+rewrite_field(bounds,0,"e");
    }
    return build_rewrite_query(sql,inputs,draft,path);
}

// EXCLUDE is an ordered concatenation of subframes, never state subtraction.
struct StateFrameWindowSelection {
    const d::BoundWindowExpression *window;
    std::optional<WindowCoordinateOffset> start, end;
    bool peers, empty_left, empty_right;
    d::unique_ptr<d::LogicalAggregate> aggregate;
};

std::optional<StateFrameWindowSelection> select_global_state_frame_window(d::LogicalOperator &op) {
    if(!state_aggregates || !range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900 || !complete_window_output(op))return {};
    using B=d::WindowBoundary;using X=d::WindowExcludeMode;
    const d::BoundWindowExpression *first=nullptr;
    std::optional<WindowCoordinateOffset> start,end;
    bool peers=false,ordered=false;
    const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
    d::vector<d::unique_ptr<d::Expression>> calls;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.WindowFunction() || !w.Partitions().empty() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        if(w.WindowExclude()!=X::NO_OTHER && w.WindowExclude()!=X::CURRENT_ROW &&
            w.WindowExclude()!=X::GROUP && w.WindowExclude()!=X::TIES)return {};
        start=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
        end=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
        if((!start && w.WindowStart()!=B::UNBOUNDED_PRECEDING) ||
            (!end && w.WindowEnd()!=B::UNBOUNDED_FOLLOWING))return {};
        ordered |= !w.OrderBy().empty() &&
            w.AggregateFunction()->GetOrderDependent()==d::AggregateOrderDependent::ORDER_DEPENDENT;
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        peers=(start && start->peers) || (end && end->peers) || w.WindowExclude()==X::GROUP || w.WindowExclude()==X::TIES;
        d::vector<d::unique_ptr<d::Expression>> args;
        for(const auto &arg:w.GetChildren())args.push_back(arg->Copy());
        calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*w.AggregateFunction(),std::move(args),
            w.Filter()?w.Filter()->Copy():nullptr,w.BindInfo()?w.BindInfo()->Copy():nullptr,d::AggregateType::NON_DISTINCT));
    }
    const bool unbounded_start=!start,unbounded_end=!end;
    if(!unbounded_start && !unbounded_end)return {};
    const auto exclude=first->WindowExclude();
    if(exclude==X::NO_OTHER && !(unbounded_start && unbounded_end && ordered))return {};
    if(((start && start->range) || (end && end->range)) && first->OrderBy().size()!=1)return {};
    auto aggregate = d::make_uniq<d::LogicalAggregate>(d::TableIndex(0),d::TableIndex(1),std::move(calls));
    if(!state_aggregate_eligible(*aggregate))return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    // The frame direction can prove a residual piece empty before building it.
    const auto prefix_before_peer=[](B bound) {
        return bound==B::CURRENT_ROW_ROWS || bound==B::CURRENT_ROW_GROUPS || bound==B::CURRENT_ROW_RANGE ||
            bound==B::EXPR_PRECEDING_ROWS || bound==B::EXPR_PRECEDING_GROUPS || bound==B::EXPR_PRECEDING_RANGE;
    };
    const auto suffix_after_peer=[](B bound) {
        return bound==B::CURRENT_ROW_ROWS || bound==B::CURRENT_ROW_GROUPS || bound==B::CURRENT_ROW_RANGE ||
            bound==B::EXPR_FOLLOWING_ROWS || bound==B::EXPR_FOLLOWING_GROUPS || bound==B::EXPR_FOLLOWING_RANGE;
    };
    const bool peer_exclusion=exclude==X::GROUP || exclude==X::TIES;
    const bool empty_left=!unbounded_start && (peer_exclusion?suffix_after_peer(first->WindowStart()):
        first->WindowStart()==B::CURRENT_ROW_ROWS || first->WindowStart()==B::EXPR_FOLLOWING_ROWS);
    const bool empty_right=!unbounded_end && (peer_exclusion?prefix_before_peer(first->WindowEnd()):
        first->WindowEnd()==B::CURRENT_ROW_ROWS || first->WindowEnd()==B::EXPR_PRECEDING_ROWS);
    return StateFrameWindowSelection{first, start, end, peers, empty_left, empty_right, std::move(aggregate)};
}

// Unbounded pieces use owner scans; bounded pieces use a native Window over state columns.
p::OutputRef build_global_state_frame_window(d::LogicalOperator &op, const StateFrameWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    using X=d::WindowExcludeMode;
    const auto &window = *selection.window;
    const auto exclude = window.WindowExclude();
    const bool unbounded_start = !selection.start, unbounded_end = !selection.end;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size(),n=op.expressions.size();
    const auto framed=window_frame_rows(op,data,order,window,selection.start,selection.end,selection.peers,draft,path);
    auto frame=range_input(0,framed,draft);
    const auto extent=build_rewrite_query("SELECT max("+rewrite_field(frame,m,"f")+") AS n FROM "+
        rewrite_scan(frame,"f"),{frame},draft,path);
    auto total=range_input(1,extent,draft);
    const auto owned=build_rewrite_query("SELECT f.*,CAST(((CAST("+rewrite_field(frame,m,"f")+
        " AS HUGEINT)-1)*"+std::to_string(buckets)+")//"+rewrite_field(total,0,"t")+"+1 AS BIGINT) AS owner FROM "+
        rewrite_scan(frame,"f")+" CROSS JOIN "+rewrite_scan(total,"t"),{frame,total},draft,path);
    auto source=range_input(0,owned,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(source,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings(),before=op.children[0]->GetColumnBindings();
        const auto index=rewrite_table_index(*body.root);
        auto aggregate=d::make_uniq<d::LogicalAggregate>(index,d::TableIndex(index.index+1),d::vector<d::unique_ptr<d::Expression>>{});
        for(const auto &call:selection.aggregate->expressions)aggregate->expressions.push_back(call->Copy());
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(before[i],bindings[i]);
        replace.VisitOperatorBindings(*aggregate);
        aggregate->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
        aggregate->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+5]));
        aggregate->children.push_back(std::move(body.root));aggregate->ResolveOperatorTypes();body.root=std::move(aggregate);
    });
    const auto partial=build_state_aggregate(*body.root,draft,path,owned,true);
    require(bool(partial),"state frame lost its proven native state layout");
    const auto leaves=*partial;
    const auto rid=rewrite_field(source,m,"d"),lo=rewrite_field(source,m+1,"d"),hi=rewrite_field(source,m+2,"d");
    const auto before=exclude==X::CURRENT_ROW?rid:rewrite_field(source,m+3,"d");
    const auto after=exclude==X::CURRENT_ROW?rid:rewrite_field(source,m+4,"d");
    const auto left_end=exclude==X::NO_OTHER?hi:"least("+hi+",CAST("+before+" AS HUGEINT)-1)";
    const auto right_begin="greatest("+lo+",CAST("+after+" AS HUGEINT)+1)";
    // The finite residual keeps one row per global row ID. Its offsets are
    // materialized BIGINT columns before the native bounded Window is selected.
    const auto bounded_piece=[&](bool right) {
        auto states=range_input(1,leaves,draft);
        const auto row="CAST("+rid+" AS HUGEINT)";
        const auto begin=right?"greatest(("+right_begin+")-"+row+",1::HUGEINT)":
            "greatest("+row+"-"+lo+",0::HUGEINT)";
        const auto finish=right?"greatest("+hi+"-"+row+",0::HUGEINT)":
            "greatest("+row+"-("+left_end+"),1::HUGEINT)";
        std::string sql="SELECT "+rid+" AS rid,CAST("+begin+" AS BIGINT) AS a,CAST("+finish+" AS BIGINT) AS z";
        for(size_t i=0;i<n;++i)sql+=","+rewrite_field(states,2+i,"s")+" AS state_"+std::to_string(i);
        const auto input=build_rewrite_query(sql+" FROM "+rewrite_scan(source,"d")+" JOIN "+rewrite_scan(states,"s")+
            " ON "+rid+"="+rewrite_field(states,0,"s"),{source,states},draft,path);
        auto values=range_input(0,input,draft);sql="SELECT "+rewrite_field(values,0,"v")+" AS rid";
        for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(values,3+i,"v")+") OVER (ORDER BY "+
            rewrite_field(values,0,"v")+" ROWS BETWEEN "+rewrite_field(values,1,"v")+(right?" FOLLOWING":" PRECEDING")+
            " AND "+rewrite_field(values,2,"v")+(right?" FOLLOWING":" PRECEDING")+") AS state_"+std::to_string(i);
        return build_rewrite_query(sql+" FROM "+rewrite_scan(values,"v"),{values},draft,path);
    };
    std::optional<p::OutputRef> left,right;
    if(unbounded_start)left=window_state_scan(leaves,n,false,false,draft,path);
    else if(!selection.empty_left)left=bounded_piece(false);
    if(exclude!=X::NO_OTHER) {
        if(unbounded_end)right=window_state_scan(leaves,n,true,false,draft,path);
        else if(!selection.empty_right)right=bounded_piece(true);
    }
    const auto requests=build_rewrite_query("SELECT d.*,CASE WHEN ("+left_end+")>="+lo+" THEN CAST(("+
        left_end+") AS BIGINT) ELSE NULL::BIGINT END AS left_key,CASE WHEN ("+right_begin+")<="+hi+
        " THEN CAST(("+right_begin+") AS BIGINT) ELSE NULL::BIGINT END AS right_key FROM "+rewrite_scan(source,"d"),{source},draft,path);
    auto request=range_input(0,requests,draft);
    std::vector<NativeRegionInput> inputs{request};
    std::optional<NativeRegionInput> l,r,middle;
    if(left){l=range_input(static_cast<uint32_t>(inputs.size()),*left,draft);inputs.push_back(*l);}
    if(right){r=range_input(static_cast<uint32_t>(inputs.size()),*right,draft);inputs.push_back(*r);}
    if(exclude==X::TIES){middle=range_input(static_cast<uint32_t>(inputs.size()),leaves,draft);inputs.push_back(*middle);}
    std::string sql="SELECT ";for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(request,i,"d");}
    for(size_t i=0;i<n;++i) {
        std::string state=l?rewrite_field(*l,1+i,"l"):std::string();
        if(middle) {
            const auto current="CASE WHEN "+rewrite_field(request,m,"d")+" BETWEEN "+
                rewrite_field(request,m+1,"d")+" AND "+rewrite_field(request,m+2,"d")+" THEN "+
                rewrite_field(*middle,2+i,"c")+" ELSE NULL END";
            state=state.empty()?current:window_state_concat(state,current);
        }
        if(r)state=state.empty()?rewrite_field(*r,1+i,"r"):window_state_concat(state,rewrite_field(*r,1+i,"r"));
        require(!state.empty(),"state frame has no ordered subframe producer");
        sql+=","+state+" AS state_"+std::to_string(i);
    }
    sql+=" FROM "+rewrite_scan(request,"d");
    if(l)sql+=" LEFT JOIN "+rewrite_scan(*l,"l")+" ON "+rewrite_field(request,unbounded_start?m+6:m,"d")+"="+rewrite_field(*l,0,"l");
    if(r)sql+=" LEFT JOIN "+rewrite_scan(*r,"r")+" ON "+rewrite_field(request,unbounded_end?m+7:m,"d")+"="+rewrite_field(*r,0,"r");
    if(middle)sql+=" LEFT JOIN "+rewrite_scan(*middle,"c")+" ON "+rewrite_field(request,m,"d")+"="+rewrite_field(*middle,0,"c");
    const auto combined=build_rewrite_query(sql,inputs,draft,path);
    const auto empty=window_empty_aggregate_values(op,*selection.aggregate,data,draft,path);
    auto value=range_input(0,combined,draft),zero=range_input(1,empty,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(value,i,"v");}
    for(size_t i=0;i<n;++i) {
        const auto state=rewrite_field(value,m+i,"v"),empty_value=rewrite_field(zero,i,"z");
        if(window_nonnull(op.expressions[i]->Cast<d::BoundWindowExpression>()))
            sql+=",coalesce(finalize("+state+"),"+empty_value+")";
        else sql+=",CASE WHEN "+state+" IS NULL THEN "+empty_value+" ELSE finalize("+state+") END";
    }
    const auto result=build_rewrite_query(sql+" FROM "+rewrite_scan(value,"v")+" CROSS JOIN "+rewrite_scan(zero,"z"),{value,zero},draft,path);
    semantic_order[result]={};return result;
}

// Value frames are ordered subintervals. Reuse distributed row/peer coordinates
// and equality lookups; only O(groups) boundary metadata is grouped, never an
// unbounded copy of the payload for each owner.
struct FramedValueWindowSelection {
    const d::BoundWindowExpression *window;
    std::optional<WindowCoordinateOffset> start, end;
    bool peers;
};

std::optional<FramedValueWindowSelection> select_global_framed_value_window(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    using B=d::WindowBoundary;using E=d::ExpressionType;
    const d::BoundWindowExpression *first=nullptr;
    std::optional<WindowCoordinateOffset> start,end;
    bool peers=false;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() ||
            w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty())return {};
        const auto kind=w.WindowFunction()->window_enum;
        if(kind!=E::WINDOW_FIRST_VALUE && kind!=E::WINDOW_LAST_VALUE && kind!=E::WINDOW_NTH_VALUE)return {};
        if(w.GetChildren().size()!=(kind==E::WINDOW_NTH_VALUE?2U:1U) ||
            !w.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(w.GetReturnType()) ||
            (kind==E::WINDOW_NTH_VALUE && w.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT))return {};
        const auto name=kind==E::WINDOW_FIRST_VALUE?"first_value":kind==E::WINDOW_LAST_VALUE?"last_value":"nth_value";
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name)return {};
        for(const auto &arg:w.GetChildren())if(arg->CanThrow() || arg->IsVolatile() || !arg->IsConsistent())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        start=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
        end=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
        if((!start && w.WindowStart()!=B::UNBOUNDED_PRECEDING) ||
            (!end && w.WindowEnd()!=B::UNBOUNDED_FOLLOWING))return {};
        peers=(start && start->peers) || (end && end->peers) ||
            w.WindowExclude()==d::WindowExcludeMode::GROUP || w.WindowExclude()==d::WindowExcludeMode::TIES;
    }
    if((start && start->expression) || (end && end->expression)) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip || !state_aggregates)return {};
        if(((start && start->range) || (end && end->range)) && first->OrderBy().size()!=1)return {};
    }
    if(!start && !end && first->WindowExclude()==d::WindowExcludeMode::NO_OTHER)return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return FramedValueWindowSelection{first, start, end, peers};
}

p::OutputRef build_global_framed_value_window(d::LogicalOperator &op, const FramedValueWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    using E=d::ExpressionType;
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();
    auto framed=window_frame_rows(op,data,order,window,selection.start,selection.end,selection.peers,draft,path);
    std::string sql;
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();const auto kind=w.WindowFunction()->window_enum;
        const auto width=draft.plan().output(framed).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(w.GetChildren()[0]->Copy());
        args.push_back(kind==E::WINDOW_NTH_VALUE?w.GetChildren()[1]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        const auto values=append_rewrite_values(framed,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto a=range_input(0,values,draft);
        const auto lo=rewrite_field(a,m+1,"a"),hi=rewrite_field(a,m+2,"a"),rid=rewrite_field(a,m,"a");
        std::vector<std::pair<std::string,std::string>> segments;
        const auto exclude=w.WindowExclude();
        if(exclude==d::WindowExcludeMode::NO_OTHER)segments.push_back({lo,hi});
        else {
            const auto before=exclude==d::WindowExcludeMode::CURRENT_ROW?rid:rewrite_field(a,m+3,"a");
            const auto after=exclude==d::WindowExcludeMode::CURRENT_ROW?rid:rewrite_field(a,m+4,"a");
            segments.push_back({lo,"least("+hi+",CAST("+before+" AS HUGEINT)-1)"});
            if(exclude==d::WindowExcludeMode::TIES)
                segments.push_back({"greatest("+lo+",CAST("+rid+" AS HUGEINT))","least("+hi+",CAST("+rid+" AS HUGEINT))"});
            segments.push_back({"greatest("+lo+",CAST("+after+" AS HUGEINT)+1)",hi});
        }
        std::vector<std::string> lengths;std::string count="0::HUGEINT";
        for(const auto &segment:segments){lengths.push_back("greatest(("+segment.second+")-("+segment.first+")+1,0::HUGEINT)");count+="+"+lengths.back();}
        const auto index=kind==E::WINDOW_LAST_VALUE?"("+count+")":"CAST("+rewrite_field(a,width+1,"a")+" AS HUGEINT)";
        std::string target="CASE WHEN "+index+" IS NULL OR "+index+"<1 THEN NULL::HUGEINT";
        std::string consumed="0::HUGEINT";
        for(size_t i=0;i<segments.size();++i) {
            target+=" WHEN "+index+"<=("+consumed+"+"+lengths[i]+") THEN ("+segments[i].first+")+"+index+"-("+consumed+")-1";
            consumed+="+"+lengths[i];
        }
        target+=" ELSE NULL::HUGEINT END";
        const auto requested=build_rewrite_query("SELECT a.*,CAST(("+target+") AS BIGINT) AS target FROM "+rewrite_scan(a,"a"),{a},draft,path);
        auto r=range_input(0,values,draft);
        const auto lookup=build_rewrite_query("SELECT "+rewrite_field(r,m,"r")+" AS rid,"+rewrite_field(r,width,"r")+
            " AS value FROM "+rewrite_scan(r,"r"),{r},draft,path);
        auto l=range_input(0,requested,draft),v=range_input(1,lookup,draft);sql="SELECT ";
        for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(l,i,"l");}
        sql+=","+rewrite_field(v,1,"v")+" AS value FROM "+rewrite_scan(l,"l")+" LEFT JOIN "+rewrite_scan(v,"v")+
            " ON "+rewrite_field(l,width+2,"l")+"="+rewrite_field(v,0,"v");
        framed=build_rewrite_query(sql,{l,v},draft,path);
    }
    auto result=range_input(0,framed,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+5+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
    semantic_order[output]={};return output;
}

const d::BoundWindowExpression *select_global_navigation_window(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() || op.types.size()>9900 ||
        op.children[0]->types.empty())return {};
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.GetChildren().empty())return {};
        const auto kind = w.WindowFunction()->window_enum;
        const bool navigation = kind == d::ExpressionType::WINDOW_LEAD || kind == d::ExpressionType::WINDOW_LAG;
        const bool nth = kind == d::ExpressionType::WINDOW_NTH_VALUE;
        const bool first_value = kind == d::ExpressionType::WINDOW_FIRST_VALUE;
        const bool last_value = kind == d::ExpressionType::WINDOW_LAST_VALUE;
        if (!navigation && !nth && !first_value && !last_value) return {};
        if (navigation ? w.GetChildren().size() > 3 : w.GetChildren().size() != (nth ? 2U : 1U)) return {};
        // Value functions consume their frame, unlike ordinary LEAD/LAG. Only
        // a complete frame can use an absolute global position here.
        if(navigation && ((w.StartExpr() && (w.StartExpr()->CanThrow() || w.StartExpr()->IsVolatile() || !w.StartExpr()->IsConsistent())) ||
            (w.EndExpr() && (w.EndExpr()->CanThrow() || w.EndExpr()->IsVolatile() || !w.EndExpr()->IsConsistent()))))return {};
        if (!navigation && (w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER || w.StartExpr() || w.EndExpr() ||
            w.WindowStart() != d::WindowBoundary::UNBOUNDED_PRECEDING ||
            w.WindowEnd() != d::WindowBoundary::UNBOUNDED_FOLLOWING)) return {};
        const auto name = kind == d::ExpressionType::WINDOW_LEAD ? "lead" :
            kind == d::ExpressionType::WINDOW_LAG ? "lag" : nth ? "nth_value" : first_value ? "first_value" : "last_value";
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name ||
            !w.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(w.GetReturnType()) ||
            (w.GetChildren().size()>1 && w.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT) ||
            (w.GetChildren().size()>2 && !w.GetChildren()[2]->GetReturnType().EqualsIncludingCollation(w.GetReturnType())))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        for(const auto &arg:w.GetChildren())if(arg->CanThrow() || arg->IsVolatile() || !arg->IsConsistent())return {};
    }
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return first;
}

// DuckDB's LeadLagIndex algorithm: number the row, shift its position, then
// look up the value at that position through a distributed equality join.
p::OutputRef build_global_navigation_window(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selected.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    auto input=range_input(0,numbered,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(input,m,"d")+") AS n FROM "+rewrite_scan(input,"d"),{input},draft,path);
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        const auto width=draft.plan().output(numbered).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(w.GetChildren()[0]->Copy());
        args.push_back(w.GetChildren().size()>1?w.GetChildren()[1]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        args.push_back(w.GetChildren().size()>2?w.GetChildren()[2]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value(w.GetReturnType())));
        const auto values=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto a=range_input(0,values,draft),count=range_input(1,total,draft);
        const auto offset=rewrite_field(a,width+1,"a");
        const auto kind = w.WindowFunction()->window_enum;
        const auto target = kind == d::ExpressionType::WINDOW_FIRST_VALUE ? std::string("1::HUGEINT") :
            kind == d::ExpressionType::WINDOW_LAST_VALUE ? "CAST(" + rewrite_field(count,0,"n") + " AS HUGEINT)" :
            kind == d::ExpressionType::WINDOW_NTH_VALUE ? "CAST(" + offset + " AS HUGEINT)" :
            "(CAST("+rewrite_field(a,m,"a")+" AS HUGEINT)"+
                (kind==d::ExpressionType::WINDOW_LEAD?"+":"-")+"CAST("+offset+" AS HUGEINT))";
        const auto shifted=build_rewrite_query("SELECT a.*,CASE WHEN "+target+" BETWEEN 1 AND "+rewrite_field(count,0,"n")+
            " THEN CAST("+target+" AS BIGINT) ELSE NULL::BIGINT END AS target FROM "+rewrite_scan(a,"a")+
            " CROSS JOIN "+rewrite_scan(count,"n"),{a,count},draft,path);
        auto right=range_input(0,values,draft);
        const auto lookup=build_rewrite_query("SELECT "+rewrite_field(right,m,"v")+" AS rid,"+
            rewrite_field(right,width,"v")+" AS value FROM "+rewrite_scan(right,"v"),{right},draft,path);
        auto left=range_input(0,shifted,draft),result=range_input(1,lookup,draft);std::string sql="SELECT ";
        for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(left,i,"a");}
        sql+=",CASE WHEN "+rewrite_field(left,width+1,"a")+" IS NULL THEN NULL WHEN "+rewrite_field(result,0,"v")+
            " IS NULL THEN "+rewrite_field(left,width+2,"a")+" ELSE "+rewrite_field(result,1,"v")+" END AS value FROM "+
            rewrite_scan(left,"a")+" LEFT JOIN "+rewrite_scan(result,"v")+" ON "+rewrite_field(left,width+3,"a")+
            "="+rewrite_field(result,0,"v");
        numbered=build_rewrite_query(sql,{left,result},draft,path);
    }
    auto result=range_input(0,numbered,draft);std::string sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+1+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
    semantic_order[output]={};return output;
}
