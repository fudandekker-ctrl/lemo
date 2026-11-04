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

// Finite ROWS frames use overlapping, complete logical owner partitions. Only
// boundary rows are replicated; the native Window still receives every row in
// its declared hash partition. Original rows are selected after evaluation.
std::optional<p::OutputRef> build_global_bounded_window(d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    if(buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9980)return {};
    uint64_t preceding=0,following=0;
    bool peer_space=false;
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
        if(boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS)peer_space=true;
        else if(boundary!=B::EXPR_PRECEDING_ROWS && boundary!=B::EXPR_FOLLOWING_ROWS)return false;
        auto n=constant(offset);if(!n || *n<0)return false;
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
            auto offset=w.GetChildren().size()>1?constant(w.GetChildren()[1].get()):std::optional<int64_t>(1);
            if(!offset || *offset==INT64_MIN)return {};
            const bool before=(function->window_enum==d::ExpressionType::WINDOW_LAG)==(*offset>=0);
            auto &extent=before?preceding:following;
            extent=std::max(extent,uint64_t(*offset<0?-*offset:*offset));
        } else if(!frame(w.WindowStart(),w.StartExpr().get()) || !frame(w.WindowEnd(),w.EndExpr().get()))return {};
    }
    p::SortKeys order;
    // Expressions have already been materialized by Window key preparation.
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    if(!peer_space && first->WindowExclude()!=d::WindowExcludeMode::NO_OTHER &&
        first->WindowExclude()!=d::WindowExcludeMode::CURRENT_ROW)return {};
    auto child_path=path;child_path.push_back(0);
    auto data=build(*op.children[0],draft,std::move(child_path));
    for(const auto &key:first->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();
    const auto numbered=peer_space?rewrite_peer_numbers(data,order,draft,path):rewrite_row_numbers(data,order,true,draft,path);
    auto source=range_input(0,numbered,draft);
    const auto row=rewrite_field(source,m,"d"),owner=rewrite_field(source,m+1,"d");
    const auto summaries=build_rewrite_query("SELECT "+owner+" AS owner,min("+row+") AS lo,max("+row+") AS hi FROM "+
        rewrite_scan(source,"d")+" GROUP BY "+owner,{source},draft,path);
    auto bounds=range_input(1,summaries,draft);
    const auto lo=rewrite_field(bounds,1,"b"),hi=rewrite_field(bounds,2,"b");
    std::string select="SELECT ";
    for(size_t i=0;i<m;++i){if(i)select+=',';select+=rewrite_field(source,i,"d")+" AS c"+std::to_string(i);}
    select+=","+row+" AS rid,"+rewrite_field(bounds,0,"b")+" AS owner,"+lo+" AS lo,"+hi+" AS hi";
    const auto expanded=build_rewrite_query(select+" FROM "+rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(bounds,"b")+
        " WHERE CAST("+row+" AS HUGEINT) BETWEEN CAST("+lo+" AS HUGEINT)-"+std::to_string(preceding)+
        " AND CAST("+hi+" AS HUGEINT)+"+std::to_string(following),{source,bounds},draft,path);
    auto input=range_input(0,expanded,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
        const auto bindings=body.root->GetColumnBindings(),original=op.children[0]->GetColumnBindings();
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(original[i],bindings[i]);
        for(const auto &expression:op.expressions)window->expressions.push_back(expression->Copy());
        replace.VisitOperatorBindings(*window);
        for(auto &expression:window->expressions) {
            auto &w=expression->Cast<d::BoundWindowExpression>();
            w.PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            if(!peer_space) {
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

// Associative prefix/suffix scan: per-coordinate states, owner-local native
// scans, and a scan of O(partitions) owner states. Only the latter is Single.
std::optional<p::OutputRef> build_global_cumulative_window(d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    if(!state_aggregates || buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    const d::BoundWindowExpression *first=nullptr;bool suffix=false,peers=false;
    using B=d::WindowBoundary;
    const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
    d::vector<d::unique_ptr<d::Expression>> calls;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.WindowFunction() || !w.Partitions().empty() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER ||
            w.StartExpr() || w.EndExpr())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        const auto current=[](B b){return b==B::CURRENT_ROW_ROWS || b==B::CURRENT_ROW_GROUPS || b==B::CURRENT_ROW_RANGE;};
        if(w.WindowStart()==B::UNBOUNDED_PRECEDING && current(w.WindowEnd())) {
            peers=w.WindowEnd()!=B::CURRENT_ROW_ROWS;
        } else if(current(w.WindowStart()) && w.WindowEnd()==B::UNBOUNDED_FOLLOWING) {
            suffix=true;peers=w.WindowStart()!=B::CURRENT_ROW_ROWS;
        } else return {};
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &arg:w.GetChildren())arguments.push_back(arg->Copy());
        calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*w.AggregateFunction(),std::move(arguments),
            w.Filter()?w.Filter()->Copy():nullptr,w.BindInfo()?w.BindInfo()->Copy():nullptr,d::AggregateType::NON_DISTINCT));
    }
    d::LogicalAggregate eligibility(d::TableIndex(0),d::TableIndex(1),std::move(calls));
    if(!state_aggregate_eligible(eligibility))return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:first->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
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
            for(const auto &call:eligibility.expressions)node->expressions.push_back(call->Copy());
            d::ColumnBindingReplacer replace;
            for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(original[i],bindings[i]);
            replace.VisitOperatorBindings(*node);
            if(coordinates)node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            node->children.push_back(std::move(body.root));node->ResolveOperatorTypes();body.root=std::move(node);
        });
        const auto output=build_state_aggregate(*body.root,draft,path,numbered,true);
        require(bool(output),"cumulative Window lost native aggregate state capability");return *output;
    };
    const auto leaves=aggregate(true);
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
    for(size_t i=0;i<n;++i)sql+=",finalize(combine("+rewrite_field(b,1+i,"b")+","+
        rewrite_field(a,2+n+i,"a")+")) AS value_"+std::to_string(i);
    const auto values=build_rewrite_query(sql+" FROM "+rewrite_scan(a,"a")+" CROSS JOIN "+rewrite_scan(b,"b")+
        " WHERE "+rewrite_field(a,1,"a")+"="+rewrite_field(b,0,"b"),{a,b},draft,path);
    auto original=range_input(0,numbered,draft),results=range_input(1,values,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(original,i,"d");}
    for(size_t i=0;i<n;++i)sql+=","+rewrite_field(results,i+1,"v");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(original,"d")+" JOIN "+rewrite_scan(results,"v")+
        " ON "+rewrite_field(original,m,"d")+"="+rewrite_field(results,0,"v"),{original,results},draft,path);
    semantic_order[output]={};return output;
}

// DuckDB's LeadLagIndex algorithm: number the row, shift its position, then
// look up the value at that position. A distributed equality join implements
// the lookup without gathering an arbitrary-sized navigation halo.
std::optional<p::OutputRef> build_global_navigation_window(d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() || op.types.size()>9900 ||
        op.children[0]->types.empty())return {};
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER ||
            w.StartExpr() || w.EndExpr() || w.GetChildren().empty() || w.GetChildren().size()>3 ||
            (w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_LEAD &&
             w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_LAG))return {};
        const auto name=w.WindowFunction()->window_enum==d::ExpressionType::WINDOW_LEAD?"lead":"lag";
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
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:first->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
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
        const auto target="(CAST("+rewrite_field(a,m,"a")+" AS HUGEINT)"+
            (w.WindowFunction()->window_enum==d::ExpressionType::WINDOW_LEAD?"+":"-")+"CAST("+offset+" AS HUGEINT))";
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
