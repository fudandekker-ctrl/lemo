d::TableIndex rewrite_table_index(d::LogicalOperator &root) {
    d::idx_t next=0;
    std::function<void(d::LogicalOperator &)> scan=[&](d::LogicalOperator &op) {
        for(auto table:op.GetTableIndex())next=std::max(next,table.index+1);
        for(auto &child:op.children)scan(*child);
    };scan(root);return d::TableIndex(next);
}
// Fixed-input relational rewrites. Source proxies refer to already evaluated
// producers; constructing a new native plan must never rebuild those producers.
std::map<uint32_t,NativeRegionInput> rewrite_inputs;
NativeLogicalPlan bind_rewrite_query(const std::string &sql) {
    d::Parser parser(*connection->context); parser.ParseQuery(sql);
    require(parser.statements.size()==1,"native rewrite must contain one statement");
    NativeLogicalPlan result;
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        auto bound=binder->Bind(*parser.statements[0]);
        result.root=std::move(bound.plan);result.root->ResolveOperatorTypes();
        result.types=result.root->types;result.names=std::move(bound.names);
    });
    return result;
}
std::string rewrite_scan(const NativeRegionInput &input,const char *alias) {
    return "(SELECT * FROM "+native_source_function(input.proxy.port)+"()) "+alias;
}
std::string rewrite_field(const NativeRegionInput &input,size_t column,const char *alias) {
    return std::string(alias)+"."+sql_identifier(input.proxy.names.at(column));
}
p::OutputRef build_rewrite(NativeLogicalPlan body,const std::vector<NativeRegionInput> &inputs,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    struct Scope {
        std::map<uint32_t,NativeRegionInput> &map;std::vector<uint32_t> ports;
        ~Scope(){for(auto port:ports)map.erase(port);}
    } scope{rewrite_inputs,{}};
    for(const auto &input:inputs) {
        require(rewrite_inputs.emplace(input.proxy.port,input).second,"native rewrite source already active");
        scope.ports.push_back(input.proxy.port);
    }
    return build(*body.root,draft,path);
}
p::OutputRef build_rewrite_query(const std::string &sql,const std::vector<NativeRegionInput> &inputs,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    return build_rewrite(bind_rewrite_query(sql),inputs,draft,path);
}
p::OutputRef rewritten_source(d::LogicalOperator &op,const NativeRegionInput &input,
        p::DraftPhysicalPlan &draft) {
    auto &get=op.Cast<d::LogicalGet>();
    require(get.children.empty() && !get.dynamic_filters && !get.table_filters.HasFilters(),"native rewrite source pushdown");
    const auto sources=native_fragment_sources(get);
    require(sources.size()==1 && sources[0].identity==input.proxy.identity && sources[0].types==input.proxy.types,
        "native rewrite source identity/types differ");
    std::vector<size_t> slots;
    const auto append=[&](size_t index){const auto &column=get.GetColumnIds().at(index);
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),"native rewrite source column");
        slots.push_back(column.GetPrimaryIndex());};
    if(get.projection_ids.empty())for(size_t i=0;i<get.GetColumnIds().size();++i)append(i);
    else for(auto projection:get.projection_ids)append(projection.GetIndex());
    const auto columns=draft.plan().output(input.producer).columns;
    require(slots.size()==op.types.size(),"native rewrite visible source width");
    bool identity=slots.size()==columns.size();
    for(size_t i=0;i<slots.size();++i) {
        require(slots[i]<columns.size() && op.types[i]==input.proxy.types.at(slots[i]),"native rewrite source slot/type");
        identity &= slots[i]==i;
    }
    if(identity)return input.producer;
    auto source=range_input(0,input.producer,draft);
    std::string select="SELECT ";p::Columns selected;
    for(size_t i=0;i<slots.size();++i) {
        if(i)select+=',';select+=rewrite_field(source,slots[i],"d");selected.push_back(columns[slots[i]]);
    }
    auto body=bind_rewrite_query(select+" FROM "+rewrite_scan(source,"d"));
    auto description=range_description({input.producer},std::move(selected),draft,true);
    description.inputs[0].domain=p::ConsumptionDomain::PerPartition;
    remember_range(description,std::move(body),{source},op.GetColumnBindings());
    p::LocalRegionSpec spec;spec.steps={{p::LocalStepKind::Project,description.regions[0]}};
    const p::OutputRef result{description.id,0};auto node=std::make_unique<p::PartitionLocalNode>(description,std::move(spec));
    freeze_computation(*node);draft.add_node(std::move(node));return result;
}
// A native binary sort key is a semantic ordering value, not a transport codec.
// A unique row identity makes ROWS/navigation ordering consistent across overlaps.
p::OutputRef rewrite_row_numbers(p::OutputRef data,const p::SortKeys &order,bool owners,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto width=draft.plan().output(data).columns.size();
    auto input=range_input(0,data,draft);
    const auto numbered=build_rewrite_query("SELECT d.*,row_number() OVER () AS __rewrite_identity FROM "+rewrite_scan(input,"d"),{input},draft,path);
    p::OutputRef sorted=numbered;
    if(!order.empty()) {
        auto source=range_input(0,numbered,draft);std::string key="create_sort_key(";
        for(const auto &field:order)key+=rewrite_field(source,field.value.ordinal,"d")+",'"+
            (field.descending?"DESC":"ASC")+(field.nulls_first?" NULLS FIRST":" NULLS LAST")+"',";
        key+=rewrite_field(source,width,"d")+",'ASC NULLS LAST')";
        sorted=build_rewrite_query("SELECT d.*,"+key+" AS __rewrite_sort_key FROM "+rewrite_scan(source,"d"),{source},draft,path);
    }
    auto source=range_input(0,sorted,draft);
    std::string select="SELECT ";for(size_t i=0;i<width;++i){if(i)select+=',';select+=rewrite_field(source,i,"d");}
    std::string ordering=order.empty()?"":"ORDER BY "+rewrite_field(source,width+1,"d")+" ASC NULLS LAST";
    select+=",row_number() OVER ("+ordering+") AS __rewrite_row";
    if(owners) select+=",ntile("+std::to_string(buckets)+") OVER ("+ordering+") AS __rewrite_owner";
    auto body=bind_rewrite_query(select+" FROM "+rewrite_scan(source,"d"));
    // The fixed NTILE argument is generated here, never evaluated from user SQL.
    connection->context->RunFunctionInTransaction([&] {
        std::function<void(d::LogicalOperator &)> constants=[&](d::LogicalOperator &node) {
            for(auto &e:node.expressions)if(e->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW) {
                auto &w=e->Cast<d::BoundWindowExpression>();
                if(w.WindowFunction() && w.WindowFunction()->window_enum==d::ExpressionType::WINDOW_NTILE)
                    w.GetChildrenMutable()[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(buckets));
            }
            for(auto &child:node.children)constants(*child);
        };constants(*body.root);
    });
    return build_rewrite(std::move(body),{source},draft,path);
}

p::OutputRef rewrite_peer_numbers(p::OutputRef data,const p::SortKeys &order,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);std::string ordering;
    for(const auto &key:order){if(!ordering.empty())ordering+=',';
        ordering+=rewrite_field(input,key.value.ordinal,"d")+(key.descending?" DESC":" ASC")+
            (key.nulls_first?" NULLS FIRST":" NULLS LAST");}
    const auto grouped=build_rewrite_query("SELECT d.*,dense_rank() OVER ("+(ordering.empty()?"":"ORDER BY "+ordering)+
        ") AS peer FROM "+rewrite_scan(input,"d"),{input},draft,path);
    const auto m=draft.plan().output(data).columns.size();
    auto source=range_input(0,grouped,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(source,m,"d")+") AS peers FROM "+rewrite_scan(source,"d"),{source},draft,path);
    auto summary=range_input(1,total,draft);
    // Logical owner boundaries are in peer-group space. All equal tuples stay
    // together, including NULLs; no task-local numbering or hash bucket ID is
    // treated as a globally ordered group identity.
    return build_rewrite_query("SELECT d.*,CAST(((CAST("+rewrite_field(source,m,"d")+" AS HUGEINT)-1)*"+
        std::to_string(buckets)+")//"+rewrite_field(summary,0,"s")+"+1 AS BIGINT) AS owner FROM "+
        rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(summary,"s"),{source,summary},draft,path);
}

p::OutputRef append_rewrite_values(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        d::vector<d::unique_ptr<d::Expression>> expressions,p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings();
        auto projection=d::make_uniq<d::LogicalProjection>(rewrite_table_index(*body.root),std::move(expressions));
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<original.size();++i)replace.replacement_bindings.emplace_back(original[i],bindings[i]);
        replace.VisitOperatorBindings(*projection);
        d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(body.root->types[i],bindings[i]));
        for(auto &expression:projection->expressions)fields.push_back(std::move(expression));
        projection->expressions=std::move(fields);projection->children.push_back(std::move(body.root));
        projection->ResolveOperatorTypes();body.root=std::move(projection);
    });
    return build_rewrite(std::move(body),{input},draft,path);
}
