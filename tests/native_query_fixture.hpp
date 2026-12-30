#include "expression_builders.hpp"
#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"

namespace lemo::test {
inline NativeQuery scan_query_fixture(const std::string &name, const TableDefinition &source) {
    NativeQuery query;
    query.native_root = 1; query.relational = LogicalPlan{};
    TableDefinition fixed({}, source.schema); fixed.snapshot = source.snapshot;
    query.relational->relations = {{1, name, "s", fixed}};
    NativeQueryBlock block; block.inputs = {{1, 0, "s", source.schema}};
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; block.join_root = 1;
    for (const auto &field : source.schema) {
        block.projections.push_back({field.name, bind_column(1, "s", source.schema, field.name)});
        auto output = field; output.id = block.output_schema.size() + 1;
        block.output_schema.push_back(output);
    }

    query.native_blocks = {block}; validate_native_query(query); return query;
}
inline NativeQuery sample_query_fixture(Expression percentage=integer_expression(25),Expression seed=integer_expression(42)) {
    auto query=scan_query_fixture("sample_source",TableDefinition({},{{1,"v",{LogicalTypeId::BigInt},true}}));

    query.native_blocks[0].inputs[0].sample=NativeQuerySample{std::move(percentage),std::move(seed)};
    return query;
}
inline NativeQuery row_project_set_query_fixture(NativeQueryProjectSetPhase phase=NativeQueryProjectSetPhase::AfterWindow,
        LogicalType type={LogicalTypeId::BigInt}) {
    auto query=scan_query_fixture("row_series",TableDefinition({},{{1,"k",type,true}}));

    const auto typed=[&](int64_t value){auto expression=std::make_shared<BoundExpression>(*integer_expression(value));expression->type=type;return Expression(expression);};
    auto &block=query.native_blocks[0];const auto key=bind_column(1,"s",block.inputs[0].schema,"k");
    block.project_set=NativeQueryProjectSet{{type,typed(1),key,typed(1),false},phase};
    BoundExpression marker{ExpressionKind::Scalar,type,false};marker.name="__lemo_native_series_value";marker.integer=1;
    const auto series=std::make_shared<const BoundExpression>(marker);
    block.projections={{"v",series}};block.output_schema={{1,"v",type,false}};
    return query;
}
inline NativeQuery scalar_project_set_query_fixture(const std::string &name,
        NativeQueryProjectSetPhase phase=NativeQueryProjectSetPhase::AfterWindow) {
    const bool text=name=="length" || name=="ascii" || name=="nested" || name=="case";
    const LogicalType result{text?LogicalTypeId::Integer:LogicalTypeId::BigInt};
    auto query=row_project_set_query_fixture(phase,result);auto &block=query.native_blocks[0];
    const LogicalType input{(text || name=="text_cast")?LogicalTypeId::Varchar:name=="cast"?LogicalTypeId::Double:LogicalTypeId::BigInt};
    block.inputs[0].schema[0].type=input;query.relational->relations[0].definition.schema=block.inputs[0].schema;
    const auto key=bind_column(1,"s",block.inputs[0].schema,"k");
    const auto string=[](const std::string &value){BoundExpression e{ExpressionKind::TextLiteral,{LogicalTypeId::Varchar},false};e.name=value;return std::make_shared<const BoundExpression>(e);};
    if(name=="cast" || name=="text_cast")block.project_set->generator.end=cast_expression(key,result);
    else if(name=="mod")block.project_set->generator.end=scalar_expression("mod",{key,integer_expression(3)});
    else if(name=="case"){
        BoundExpression test{ExpressionKind::IsNull,{LogicalTypeId::Boolean},false};test.children={key};
        auto zero=std::make_shared<BoundExpression>(*integer_expression(0));zero->type=result;
        BoundExpression choose{ExpressionKind::Case,result,true};choose.children={std::make_shared<const BoundExpression>(test),zero,scalar_expression("length",{key})};
        block.project_set->generator.end=std::make_shared<const BoundExpression>(choose);
    }
    else if(name=="nested")block.project_set->generator.end=scalar_expression("length",{scalar_expression("replace",{scalar_expression("upper",{key}),string("A"),string("xyz")})});
    else block.project_set->generator.end=scalar_expression(name,{key});
    return query;
}
inline NativeQuery arithmetic_project_set_query_fixture(ExpressionKind kind,
        NativeQueryProjectSetPhase phase=NativeQueryProjectSetPhase::AfterWindow,LogicalType type={LogicalTypeId::BigInt}) {
    auto query=row_project_set_query_fixture(phase,type);auto &generator=query.native_blocks[0].project_set->generator;
    auto one=std::make_shared<BoundExpression>(*integer_expression(1));one->type=type;
    BoundExpression arithmetic{kind,type,true};arithmetic.children={generator.end,one};
    generator.end=std::make_shared<const BoundExpression>(arithmetic);return query;
}
inline NativeQuery parallel_project_set_query_fixture(NativeQueryProjectSetPhase phase=NativeQueryProjectSetPhase::AfterWindow) {
    auto query=row_project_set_query_fixture(phase,{LogicalTypeId::Integer});
    auto &block=query.native_blocks[0];
    block.project_set->additional_generators={
        {{LogicalTypeId::BigInt},integer_expression(10),integer_expression(12),integer_expression(1),false},
        {{LogicalTypeId::BigInt},null_expression({LogicalTypeId::BigInt}),integer_expression(20),integer_expression(1),false}};
    block.projections.clear();block.output_schema.clear();
    for(size_t slot=0;slot<block.project_set->size();++slot){const auto type=block.project_set->at(slot).type;
        BoundExpression marker{ExpressionKind::Scalar,type,true};marker.name="__lemo_native_series_value";marker.integer=int64_t(slot+1);
        const auto name="v"+std::to_string(slot+1);block.projections.push_back({name,std::make_shared<const BoundExpression>(marker)});block.output_schema.push_back({uint32_t(slot+1),name,type,true});
    }
    return query;
}
// PG REL_17_4 tsrf.out: inner and independent calls zip in layer one;
// the outer call expands each resulting row in layer two (six rows for 1..3).
inline NativeQuery layered_project_set_query_fixture(bool parallel=false,LogicalType type={LogicalTypeId::BigInt},
        NativeQueryProjectSetPhase first=NativeQueryProjectSetPhase::AfterWindow,
        NativeQueryProjectSetPhase second=NativeQueryProjectSetPhase::AfterWindow) {
    auto query=row_project_set_query_fixture(first,type);auto &block=query.native_blocks[0];
    query.relational->relations.clear();block.inputs.clear();block.joins.clear();block.join_root=0;
    const auto number=[&](int64_t n){auto e=std::make_shared<BoundExpression>(*integer_expression(n));e->type=type;return Expression(e);};
    const auto marker=[&](size_t slot,bool nullable){BoundExpression e{ExpressionKind::Scalar,type,nullable};e.name="__lemo_native_series_value";e.integer=int64_t(slot);return std::make_shared<const BoundExpression>(e);};
    block.project_set->generator.end=number(3);
    if(parallel)block.project_set->additional_generators.push_back({type,number(2),number(4),number(1),false});
    block.additional_project_sets.push_back({{type,number(1),marker(1,parallel),number(1),false},second});
    block.projections={{"outer",marker(parallel?3:2,false)}};block.output_schema={{1,"outer",type,false}};
    if(parallel){block.projections.push_back({"independent",marker(2,true)});block.output_schema.push_back({2,"independent",type,true});}
    return query;
}
inline NativeQuery ordinal_lateral_query_fixture(bool left=false,LogicalType type={LogicalTypeId::BigInt}) {
    auto query=scan_query_fixture("ordinal_source",TableDefinition({},{{1,"k",type,true}}));
    auto &block=query.native_blocks[0];const auto key=bind_column(1,"s",block.inputs[0].schema,"k");
    const auto typed=[&](int64_t value){auto expression=std::make_shared<BoundExpression>(*integer_expression(value));expression->type=type;return Expression(expression);};
    NativeQueryInput input;input.kind=NativeQueryInputKind::IntegerSeries;input.alias="g";input.lateral=true;
    input.schema={{1,"v",type,false},{2,"n",{LogicalTypeId::BigInt},false}};
    input.generator=NativeQueryGenerator{type,typed(1),key,typed(1),true};block.inputs.push_back(input);
    BoundExpression truth{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};truth.integer=1;
    block.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,left?NativeJoinKind::Left:NativeJoinKind::Inner,std::make_shared<const BoundExpression>(truth)}};block.join_root=3;
    for(const auto &field:input.schema){auto column=std::make_shared<BoundExpression>(*bind_column(2,"g",input.schema,field.name));column->nullable=left;block.projections.push_back({field.name,column});auto output=field;output.id=block.output_schema.size()+1;output.nullable=left;block.output_schema.push_back(output);}
    return query;
}
inline NativeQuery parallel_ordinal_input_query_fixture(bool left=false,bool lateral=true) {
    auto query=ordinal_lateral_query_fixture(left,{LogicalTypeId::Integer});
    auto &block=query.native_blocks[0];auto &input=block.inputs[1];input.lateral=lateral;
    if(!lateral){auto end=std::make_shared<BoundExpression>(*integer_expression(2));end->type={LogicalTypeId::Integer};input.generator->end=end;}
    input.additional_generators={{{LogicalTypeId::BigInt},integer_expression(10),integer_expression(12),integer_expression(1),false},{{LogicalTypeId::BigInt},integer_expression(100),integer_expression(103),integer_expression(1),false}};
    input.schema={{1,"v",{LogicalTypeId::Integer},true},{2,"w",{LogicalTypeId::BigInt},true},{3,"z",{LogicalTypeId::BigInt},true},{4,"n",{LogicalTypeId::BigInt},false}};
    block.projections.resize(1);block.output_schema.resize(1);
    for(const auto &field:input.schema){auto column=std::make_shared<BoundExpression>(*bind_column(2,"g",input.schema,field.name));column->nullable=field.nullable || left;block.projections.push_back({field.name,column});auto output=field;output.id=block.output_schema.size()+1;output.nullable=column->nullable;block.output_schema.push_back(output);}
    return query;
}
// Raw ordinal generators in a derived LATERAL keep two independent scopes:
// direct columns use the current prefix; outer markers use the real parent.
inline NativeQuery ancestor_ordinal_query_fixture(bool parallel=false,bool left=false,LogicalType type={LogicalTypeId::BigInt},unsigned depth=1) {
    auto query=parallel?parallel_ordinal_input_query_fixture(left,true):ordinal_lateral_query_fixture(left,type);
    auto &nested=query.native_blocks[0];nested.parent=2;
    NativeQueryBlock owner;owner.inputs.push_back(nested.inputs[0]);
    NativeQueryInput derived;derived.query=1;derived.alias="d";derived.lateral=true;derived.schema=nested.output_schema;
    owner.inputs.push_back(derived);owner.joins=nested.joins;owner.join_root=nested.join_root;
    const auto ancestor=bind_column(1,owner.inputs[0].alias,owner.inputs[0].schema,"k");
    BoundExpression outer{ExpressionKind::Scalar,ancestor->type,ancestor->nullable};
    outer.name="__lemo_native_outer_ref";outer.integer=depth;outer.children={ancestor};
    const Expression capture=std::make_shared<const BoundExpression>(outer);
    for(size_t i=0;i<nested.inputs[1].series_size();++i) {
        auto &generator=i?nested.inputs[1].additional_generators[i-1]:*nested.inputs[1].generator;
        const auto argument=generator.type==capture->type?capture:cast_expression(capture,generator.type);
        generator.end=arithmetic_expression(ExpressionKind::Add,generator.end,argument);
    }
    for(const auto &field:derived.schema) {
        owner.projections.push_back({field.name,bind_column(2,"d",derived.schema,field.name)});
        owner.output_schema.push_back(field);
    }
    query.native_blocks.push_back(std::move(owner));query.native_root=2;
    for(unsigned level=1;level<depth;++level) {
        const auto child_id=uint32_t(query.native_blocks.size());
        auto &child=query.native_blocks.back();child.parent=child_id+1;
        NativeQueryBlock wrapper;wrapper.inputs.push_back(child.inputs[0]);
        NativeQueryInput input;input.query=child_id;input.alias="d";input.lateral=true;input.schema=child.output_schema;
        wrapper.inputs.push_back(input);wrapper.joins=child.joins;wrapper.join_root=child.join_root;
        wrapper.output_schema=child.output_schema;
        for(const auto &field:input.schema)wrapper.projections.push_back({field.name,bind_column(2,"d",input.schema,field.name)});
        query.native_blocks.push_back(std::move(wrapper));query.native_root=child_id+1;
    }
    return query;
}
// Typed query data only. All binding, validation and planning use production APIs.
inline Expression query_column(const NativeQuery &query, uint32_t input, const std::string &name) {
    const auto &source=query.native_blocks.at(0).inputs.at(input-1);
    return bind_column(input,source.alias,source.schema,name);
}
inline void query_outputs(NativeQuery &query, const std::vector<BoundProjection> &outputs) {
    auto &block=query.native_blocks.at(0);block.projections=outputs;block.output_schema.clear();
    for(const auto &output:outputs)block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),output.name,output.expression->type,output.expression->nullable});

}
// Finite v26 descriptor: the work table is a symbol for block 3, not a
// backwards/forwards query dependency. Used by codec, binding and LP assertions.
inline NativeQuery recursive_query_fixture(bool distinct=false,bool repeated=false) {
    NativeQuery query;query.relational=LogicalPlan{};query.native_root=4;
    const LogicalSchema fields{{1,"n",{LogicalTypeId::BigInt},true}};
    NativeQueryBlock anchor;anchor.parent=3;anchor.projections={{"n",integer_expression(1)}};anchor.output_schema=fields;
    NativeQueryInput working;working.kind=NativeQueryInputKind::RecursiveReference;working.loop=3;working.alias="work";working.schema=fields;
    NativeQueryBlock term;term.parent=3;term.inputs={working};term.joins={{1,0,0,NativeJoinKind::Inner,{}}};term.join_root=1;
    const auto value=bind_column(1,"work",fields,"n");
    term.projections={{"n",arithmetic_expression(ExpressionKind::Add,value,integer_expression(1))}};term.output_schema=fields;
    term.filter=comparison_expression("<",value,integer_expression(3));
    NativeQueryBlock loop;loop.kind=distinct?NativeQueryKind::UnionDistinct:NativeQueryKind::UnionAll;loop.left=1;loop.right=2;
    loop.output_schema=fields;loop.recursive=true;loop.materialized=true;loop.parent=4;
    NativeQueryBlock root;root.inputs={{0,3,"a",fields}};root.joins={{1,0,0,NativeJoinKind::Inner,{}}};root.join_root=1;
    root.projections={{"n",bind_column(1,"a",fields,"n")}};root.output_schema=fields;
    if(repeated) {
        root.inputs.push_back({0,3,"b",fields});root.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        root.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",bind_column(1,"a",fields,"n"),bind_column(2,"b",fields,"n"))});root.join_root=3;
        root.projections.push_back({"again",bind_column(2,"b",fields,"n")});root.output_schema.push_back({2,"again",{LogicalTypeId::BigInt},true});
    }
    query.native_blocks={anchor,term,loop,root};return query;
}
inline NativeQuery recursive_integer_division_fixture() {
    auto query=recursive_query_fixture();
    for(auto &block:query.native_blocks)for(auto &field:block.output_schema)field.type={LogicalTypeId::Integer};
    query.native_blocks[1].inputs[0].schema[0].type={LogicalTypeId::Integer};query.native_blocks[3].inputs[0].schema[0].type={LogicalTypeId::Integer};
    const auto one=cast_expression(integer_expression(1),{LogicalTypeId::Integer});
    query.native_blocks[0].projections[0].expression=one;
    const auto value=bind_column(1,"work",query.native_blocks[1].inputs[0].schema,"n");
    query.native_blocks[1].projections[0].expression=arithmetic_expression(ExpressionKind::Divide,arithmetic_expression(ExpressionKind::Add,value,one),one);
    query.native_blocks[1].output_schema[0].type={LogicalTypeId::Double};
    query.native_blocks[1].filter=comparison_expression("<",value,cast_expression(integer_expression(3),{LogicalTypeId::Integer}));
    query.native_blocks[3].projections[0].expression=bind_column(1,"a",query.native_blocks[3].inputs[0].schema,"n");
    return query;
}
// Owned v24 descriptors, shared by codec and LP boundary assertions.
inline NativeQuery lateral_query_fixture(bool left_outer = false) {
    auto query=scan_query_fixture("lateral_source",TableDefinition({},{{1,"k",{LogicalTypeId::BigInt},false}}));
    const auto key=query_column(query,1,"k");
    BoundExpression outer{ExpressionKind::Scalar,key->type,key->nullable};
    outer.name="__lemo_native_outer_ref";outer.integer=1;outer.children={key};
    NativeQueryBlock child;child.parent=2;child.projections={{"copy",std::make_shared<const BoundExpression>(outer)}};
    child.output_schema={{1,"copy",key->type,key->nullable}};
    auto root=query.native_blocks[0];NativeQueryInput derived;derived.query=1;derived.alias="r";
    derived.schema=child.output_schema;derived.lateral=true;root.inputs.push_back(derived);
    BoundExpression truth{ExpressionKind::BooleanLiteral,{LogicalTypeId::Boolean},false};truth.integer=1;
    root.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,left_outer?NativeJoinKind::Left:NativeJoinKind::Inner,std::make_shared<const BoundExpression>(truth)}};
    root.join_root=3;
    auto selected=*bind_column(2,"r",derived.schema,"copy");selected.nullable=left_outer;
    root.projections.push_back({"copy",std::make_shared<const BoundExpression>(selected)});
    root.output_schema.push_back({2,"copy",key->type,left_outer});
    query.native_root=2;query.native_blocks={child,root};return query;
}
inline NativeQuery lateral_row_project_set_query_fixture(bool left_outer=false) {
    auto query=lateral_query_fixture(left_outer);
    auto &child=query.native_blocks[0];const auto captured=child.projections[0].expression;
    child.project_set=NativeQueryProjectSet{{{LogicalTypeId::BigInt},integer_expression(1),captured,integer_expression(1),false},NativeQueryProjectSetPhase::AfterWindow};
    BoundExpression marker{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};marker.name="__lemo_native_series_value";marker.integer=1;
    child.projections[0].expression=std::make_shared<const BoundExpression>(marker);return query;
}
// PG LATERAL (VALUES ...) has a lateral derived Query, whose inner VALUES
// RTE holds outer Vars rather than current-level references or a lateral flag.
inline NativeQuery lateral_values_query_fixture(bool left_outer=false) {
    auto query=lateral_query_fixture(left_outer);
    auto &child=query.native_blocks[0];const auto outer=child.projections[0].expression;
    NativeQueryInput rows;rows.kind=NativeQueryInputKind::Values;rows.alias="rows";
    rows.schema={{1,"copy",{LogicalTypeId::BigInt},true}};
    rows.rows={{outer},{outer},{null_expression({LogicalTypeId::BigInt})},{integer_expression(-1)}};
    child.inputs={rows};child.joins={{1,0,0,NativeJoinKind::Inner,{}}};child.join_root=1;
    child.projections={{"copy",bind_column(1,"rows",rows.schema,"copy")}};child.output_schema=rows.schema;
    auto &root=query.native_blocks[1];root.inputs[1].schema=child.output_schema;
    root.projections[1].expression=bind_column(2,"r",child.output_schema,"copy");root.output_schema[1].nullable=true;
    return query;
}
// Profile 0: whole partition; 1: ROWS prefix; 2: RANGE peer prefix.
inline NativeQuery basic_aggregate_window_query(const TableDefinition &source,bool partitioned,unsigned profile) {
    auto query=scan_query_fixture("window_source",source);
    auto &block=query.native_blocks[0];auto outputs=block.projections;
    const std::vector<std::string> names{"count_star","count","sum","avg","min","max"};
    for(size_t i=0;i<names.size();++i) {
        NativeQueryWindow window;window.function=names[i];
        window.type=i==2?LogicalType{LogicalTypeId::Decimal,38,0}:i==3?LogicalType{LogicalTypeId::Double}:LogicalType{LogicalTypeId::BigInt};
        if(i)window.arguments={query_column(query,1,"value")};
        if(partitioned)window.partitions={query_column(query,1,"grp")};
        if(profile) {
            window.order={{query_column(query,1,"key"),false,true}};
            if(profile==1)window.order.push_back({query_column(query,1,"value"),false,true});
            window.end=NativeWindowBoundary::CurrentRow;
            window.frame_unit=profile==2?NativeWindowFrameUnit::Range:NativeWindowFrameUnit::Rows;
        } else window.end=NativeWindowBoundary::UnboundedFollowing;
        block.windows.push_back(window);
        BoundExpression slot{ExpressionKind::Scalar,window.type,i>1};slot.name="__lemo_native_window";slot.integer=i+1;
        outputs.push_back({"w"+std::to_string(i),std::make_shared<const BoundExpression>(std::move(slot))});
    }
    query_outputs(query,outputs);return query;
}
// A/B/A descriptor interleaving, mixed frames, directions and NULL policies.
// The independent SQL oracle is in native_window_rdd_execution_test.cpp.
inline NativeQuery grouped_window_query(const TableDefinition &source,unsigned profile) {
    auto query=basic_aggregate_window_query(source,true,0);
    auto &windows=query.native_blocks[0].windows;
    const auto grp=query_column(query,1,"grp"),key=query_column(query,1,"key"),value=query_column(query,1,"value");
    windows[1].partitions={key,grp}; // actual Hash(grp) can satisfy this non-prefix group
    if(profile==1) {
        for(auto &window:windows)window.order={{key,false,true},{value,false,true}};
        windows[2].frame_unit=NativeWindowFrameUnit::Range;
        windows[2].end=NativeWindowBoundary::CurrentRow; // same spec, different frame
    } else if(profile==2) {
        windows[1].partitions.clear();windows[3].partitions.clear();
        windows[4].partitions={key,grp}; // grouped Window over the real complete Single result
    } else if(profile==3) {
        windows[1].order={{key,true,false}};windows[3].order={{key,false,true}};
    } else if(profile==4) {
        const auto argument=arithmetic_expression(ExpressionKind::Add,value,integer_expression(1));
        windows[1].arguments={argument};windows[2].arguments={argument};
    }
    return query;
}
inline Expression join_key_fixture(Expression left, Expression right, bool null_safe=false) {
    return null_safe?scalar_expression("not",{scalar_expression("distinct_from",{left,right})}):comparison_expression("=",left,right);
}
inline NativeQuery join_query_fixture(const TableCatalog &tables, const std::string &left,
                                      const std::string &right, NativeJoinKind kind=NativeJoinKind::Inner,
                                      bool null_safe=false) {
    auto query=scan_query_fixture(left,tables.at(left));auto &block=query.native_blocks[0];
    const auto &source=tables.at(right);
    TableDefinition fixed({},source.schema);fixed.snapshot=source.snapshot;
    query.relational->relations.push_back({2,right,"r",fixed});block.inputs.push_back({2,0,"r",source.schema});
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,1,2,kind,join_key_fixture(query_column(query,1,"k"),query_column(query,2,"k"),null_safe)});block.join_root=3;
    return query;
}
inline NativeQuery shared_join_query_fixture(const TableDefinition &table, bool different_keys = false) {
    auto query = scan_query_fixture("events", table);
    auto &definition = query.native_blocks.front();
    definition.materialized = true;
    definition.parent = 2;
    definition.filter = comparison_expression(">", query_column(query, 1, "v"), integer_expression(0));
    const auto &columns = definition.output_schema;
    const auto left = bind_column(1, "l", columns, "k");
    const auto right = bind_column(2, "r", columns, different_keys ? "v" : "k");
    NativeQueryBlock join;
    join.inputs = {{0, 1, "l", columns}, {0, 1, "r", columns}};
    join.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}, {2, 0, 0, NativeJoinKind::Inner, {}},
        {0, 1, 2, NativeJoinKind::Inner, join_key_fixture(left, right)}};
    join.join_root = 3;
    join.projections = {{"a", bind_column(1, "l", columns, "v")}, {"b", bind_column(2, "r", columns, "v")}};
    join.output_schema = {{1, "a", {}, true}, {2, "b", {}, true}};
    query.native_blocks.push_back(std::move(join));
    query.native_root = 2;
    return query;
}

// The two filter branches deliberately reference the same two-port Union.
inline NativeQuery diamond_query_fixture(const TableDefinition &source) {
    auto query=scan_query_fixture("diamond_left",source);auto &blocks=query.native_blocks;
    blocks[0].output_schema=source.schema;
    query.relational->relations.push_back({2,"diamond_right","s",TableDefinition({},source.schema)});
    auto right=blocks[0];right.inputs[0].source=2;blocks.push_back(right);
    NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=source.schema;
    blocks.push_back(combined);
    for(bool upper:{false,true}) {
        NativeQueryBlock branch;branch.inputs={{0,3,"shared",source.schema}};
        branch.joins={{1,0,0,NativeJoinKind::Inner,{}}};branch.join_root=1;branch.output_schema=source.schema;
        const auto key=bind_column(1,"shared",source.schema,"k");
        branch.filter=comparison_expression(upper?"<=":">=",key,integer_expression(upper?2:1));
        for(const auto &field:source.schema)branch.projections.push_back({field.name,bind_column(1,"shared",source.schema,field.name)});
        blocks.push_back(branch);
    }
    combined.left=4;combined.right=5;blocks.push_back(combined);query.native_root=6;return query;
}
inline Expression aggregate_reference(const LogicalType &type, uint32_t slot, bool nullable=true) {
    BoundExpression value{ExpressionKind::Scalar,type,nullable};value.name="__lemo_native_aggregate";value.integer=slot;
    return std::make_shared<const BoundExpression>(value);
}

inline NativeQuery shared_union(const TableDefinition &table) {
    auto query = scan_query_fixture("events", table);
    auto &blocks = query.native_blocks;
    blocks.front().materialized = true;
    blocks.front().parent = 4;
    const auto columns = blocks.front().output_schema;
    for (const auto &predicate : {"<=", ">="}) {
        NativeQueryBlock branch;
        branch.inputs = {{0, 1, "s", columns}};
        branch.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
        branch.join_root = 1;
        const auto k = bind_column(1, "s", columns, "k");
        branch.filter = comparison_expression(predicate, k, integer_expression(2));
        branch.projections = {{"k", k}, {"v", bind_column(1, "s", columns, "v")}};
        branch.output_schema = columns;
        blocks.push_back(std::move(branch));
    }
    NativeQueryBlock root;
    root.kind = NativeQueryKind::UnionAll;
    root.left = 2;
    root.right = 3;
    root.output_schema = columns;
    blocks.push_back(std::move(root));
    query.native_root = 4;
    return query;
}

inline NativeQuery grouped_union_query(const TableDefinition &table, bool different_keys = false) {
    auto query = shared_union(table);
    const auto &columns = query.native_blocks.front().output_schema;
    const LogicalType count{LogicalTypeId::BigInt};
    const LogicalSchema result{{1, "k", {}, true}, {2, "n", count, false}};
    for (size_t index : {1u, 2u}) {
        auto &branch = query.native_blocks[index];
        const auto value = bind_column(1, "s", columns, "v");
        const auto key = bind_column(1, "s", columns, different_keys && index == 2 ? "v" : "k");
        branch.filter = comparison_expression(index == 1 ? "<=" : ">=", value, integer_expression(5));
        branch.aggregation = true;
        branch.groups = {key};
        branch.aggregates = {{"count_star", count, {}}};
        branch.projections = {{"k", key}, {"n", aggregate_reference(count, 1, false)}};
        branch.output_schema = result;
    }
    query.native_blocks.back().output_schema = result;
    return query;
}

// Existing Window functions over actual same-block child scopes. Shapes:
// 0 left Join, 1 grouped/HAVING, 2 aggregate-slot key, 3 aliased group key,
// 4 global aggregate, 5 VALUES. All use one canonical ROW_NUMBER spec.
inline NativeQuery window_child_query(const TableDefinition &source,unsigned shape) {
    auto query=scan_query_fixture("window_child",source);
    auto &block=query.native_blocks[0];
    const auto key=query_column(query,1,source.schema[0].name);
    const auto value=query_column(query,1,source.schema[1].name);
    NativeQueryWindow window;window.function="row_number";window.type={LogicalTypeId::BigInt};
    std::vector<BoundProjection> outputs;
    if(shape==0) {
        block.inputs.push_back({1,0,"r",source.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        const auto right_key=query_column(query,2,source.schema[0].name);
        const auto right_value=query_column(query,2,source.schema[1].name);
        block.joins.push_back({0,1,2,NativeJoinKind::Left,comparison_expression("=",key,right_key)});block.join_root=3;
        window.partitions={key};window.order={{value,false,true},{right_value,false,true}};
        outputs={{"k",key},{"v",value},{"r",right_value}};
    } else if(shape<5) {
        block.aggregation=true;block.aggregates={{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
        const auto count=aggregate_reference({LogicalTypeId::BigInt},1,false);
        const auto group=shape==3?arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)):key;
        if(shape!=4)block.groups={group};
        block.having=comparison_expression(">",count,integer_expression(3));
        if(shape!=4) {
            outputs.push_back({"k",group});
            window.partitions={shape==2?count:group};
        }
        window.order={{shape==2?group:count,false,true}};
        outputs.push_back({"n",count});
    } else {
        block.inputs[0].source=0;block.inputs[0].kind=NativeQueryInputKind::Values;
        // The two-column recipe owns its actual schema, including NULL facts.
        block.inputs[0].schema.resize(2);query.relational->relations.clear();
        block.inputs[0].rows={{integer_expression(1),integer_expression(2)},
            {integer_expression(1),integer_expression(2)},{integer_expression(2),integer_expression(1)}};
        window.partitions={key};window.order={{value,false,true}};outputs={{"k",key},{"v",value}};
    }
    block.windows={window};
    BoundExpression slot{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};slot.name="__lemo_native_window";slot.integer=1;
    outputs.push_back({"rn",std::make_shared<const BoundExpression>(std::move(slot))});
    query_outputs(query,outputs);return query;
}

inline NativeQuery ranked_filter_query(const TableDefinition &source, int64_t limit) {
    auto window=scan_query_fixture("window_source",source);
    NativeQueryWindow call;call.function="row_number";call.type={LogicalTypeId::BigInt};
    call.partitions={query_column(window,1,"grp")};
    call.order={{query_column(window,1,"key"),false,true},{query_column(window,1,"value"),false,false}};
    window.native_blocks[0].windows={call};
    auto projected=window.native_blocks[0].projections;
    BoundExpression slot{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};slot.name="__lemo_native_window";slot.integer=1;
    projected.push_back({"rn",std::make_shared<const BoundExpression>(std::move(slot))});query_outputs(window,projected);
    const auto schema=window.native_blocks[0].output_schema;
    NativeQueryBlock upper;upper.inputs={{0,1,"ranked",schema}};upper.joins={{1,0,0,NativeJoinKind::Inner,{}}};upper.join_root=1;
    upper.filter=comparison_expression("<=",bind_column(1,"ranked",schema,"rn"),integer_expression(limit));
    for(const auto &field:schema)upper.projections.push_back({field.name,bind_column(1,"ranked",schema,field.name)});
    upper.output_schema=schema;window.native_blocks.push_back(upper);window.native_root=2;
    return window;
}

// Terminal profiles: plain Sort, partitioned TopK, hidden rank TopK,
// zero Limit, unordered slice, offset-only, offset past end, Sort fallback.
inline NativeQuery window_terminal_query(const TableDefinition &source,unsigned profile) {
    auto query=scan_query_fixture("window_terminal",source);
    auto &block=query.native_blocks[0];
    const auto key=query_column(query,1,source.schema[0].name);
    const auto value=query_column(query,1,source.schema[1].name);
    NativeQueryWindow window;window.function="row_number";window.type={LogicalTypeId::BigInt};
    if(profile==1)window.partitions={key};
    window.order={{key,false,true},{value,false,false}};block.windows={window};
    BoundExpression slot{ExpressionKind::Scalar,{LogicalTypeId::BigInt},false};slot.name="__lemo_native_window";slot.integer=1;
    const auto rank=std::make_shared<const BoundExpression>(std::move(slot));
    std::vector<BoundProjection> outputs{{"k",key},{"v",value}};
    if(profile!=2)outputs.push_back({"renamed_rank",rank});
    if(profile<3 || profile>5) {
        block.order={{rank,profile==1 || profile==2,false}};
        if(profile==1){block.order.push_back({key,false,true});block.order.push_back({value,false,false});}
    }
    if(profile) {
        block.has_slice=true;
        if(profile!=5)block.limit=profile==3?0:3;
        block.offset=profile==6?100:profile==3?0:profile==5?2:1;
    }
    query_outputs(query,outputs);return query;
}

// Window outputs are ordinary columns of a derived block. Profiles:
// 0 ordered prefix groups, 1 non-prefix inherited route, 2 actual Single,
// 3 unrelated groups (new Hash), 4 global aggregate, 5 native SUM type bridge,
// 6 HAVING removes every group, 7 hidden group keys, 8 empty input/global COUNT.
inline NativeQuery window_aggregate_consumer_query(const TableDefinition &source,unsigned profile) {
    auto query=scan_query_fixture("window_aggregate",source);
    auto &inner=query.native_blocks[0];const auto input_outputs=inner.projections;
    NativeQueryWindow window;window.function=profile==5?"sum":"row_number";
    window.type=profile==5?LogicalType{LogicalTypeId::Decimal,38,0}:LogicalType{LogicalTypeId::BigInt};
    const auto grp=query_column(query,1,"grp"),key=query_column(query,1,"key"),value=query_column(query,1,"value");
    if(profile!=2)window.partitions={grp};
    if(profile==5) {window.arguments={value};window.end=NativeWindowBoundary::UnboundedFollowing;}
    else window.order={{grp,false,true},{key,false,true},{value,false,true}};
    inner.windows={window};
    if(profile==8)inner.filter=comparison_expression("=",integer_expression(0),integer_expression(1));
    BoundExpression marker{ExpressionKind::Scalar,window.type,profile==5};marker.name="__lemo_native_window";marker.integer=1;
    auto outputs=input_outputs;outputs.push_back({"w",std::make_shared<const BoundExpression>(marker)});query_outputs(query,outputs);
    const auto schema=inner.output_schema;inner.parent=2;
    NativeQueryBlock outer;outer.inputs={{0,1,"ranked",schema}};
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
    outer.aggregation=true;
    const auto g=bind_column(1,"ranked",schema,"grp"),k=bind_column(1,"ranked",schema,"key"),w=bind_column(1,"ranked",schema,"w");
    if(profile!=4 && profile!=8)outer.groups=profile==3?std::vector<Expression>{k}:
        profile==1?std::vector<Expression>{k,g}:std::vector<Expression>{g,k};
    outer.aggregates={{"max",window.type,{w},false,{}},{"count_star",{LogicalTypeId::BigInt},{},false,{}}};
    std::vector<BoundProjection> selected;
    for(size_t i=0;profile!=7 && i<outer.groups.size();++i)selected.push_back({"g"+std::to_string(i),outer.groups[i]});
    const auto maximum=aggregate_reference(window.type,1,true),count=aggregate_reference({LogicalTypeId::BigInt},2,false);
    selected.push_back({"maximum",maximum});selected.push_back({"n",count});
    outer.having=profile==8?comparison_expression("=",count,integer_expression(0)):
        comparison_expression(">",maximum,integer_expression(profile==6?100000:1));
    query.native_blocks.push_back(std::move(outer));query.native_root=2;
    auto &block=query.native_blocks.back();block.projections=std::move(selected);
    for(const auto &projection:block.projections)block.output_schema.push_back({uint32_t(block.output_schema.size()+1),projection.name,
        projection.expression->type,projection.expression->nullable});
    return query;
}

// DISTINCT after an actual Window, in the existing qualified BIGINT domain.
// 0 inherited Hash subset; 1 reordered/aliased keys; 2 Single;
// 3 hidden original route (real new Hash); 4 nullable MAX; 5 runtime empty.
inline NativeQuery window_distinct_consumer_query(const TableDefinition &source,unsigned profile) {
    auto query=scan_query_fixture("window_set",source);
    auto &block=query.native_blocks[0];
    NativeQueryWindow window;window.function=profile==4?"max":"count_star";window.type={LogicalTypeId::BigInt};
    if(profile!=2)window.partitions={query_column(query,1,"grp")};
    if(profile==4)window.arguments={query_column(query,1,"value")};
    window.end=NativeWindowBoundary::UnboundedFollowing;block.windows={window};
    BoundExpression marker{ExpressionKind::Scalar,window.type,profile==4};marker.name="__lemo_native_window";marker.integer=1;
    const auto value=std::make_shared<const BoundExpression>(marker);
    const auto group=query_column(query,1,profile==3?"key":"grp");
    query_outputs(query,profile==1?std::vector<BoundProjection>{{"w",value},{"g",group}}:
        std::vector<BoundProjection>{{"g",group},{"w",value}});
    if(profile==5)block.filter=comparison_expression(">",query_column(query,1,"value"),integer_expression(100000));
    block.distinct=true;return query;
}
// Source set rules own all rewriting. The branches keep their Window outputs
// and native occurrences; the right branch changes its source bag before Window.
inline NativeQuery window_set_consumer_query(const TableDefinition &source,NativeQueryKind kind,unsigned profile) {
    auto query=window_distinct_consumer_query(source,profile==1?2:profile==2?4:profile==5?1:0);
    auto left=query.native_blocks[0];left.distinct=false;left.parent=3;auto right=left;
    right.filter=comparison_expression(">",query_column(query,1,"value"),integer_expression(15));
    if(profile==2)right.filter=comparison_expression("=",query_column(query,1,"key"),integer_expression(1));
    if(profile==3 || profile==4)(profile==3?right:left).filter=
        comparison_expression(">",query_column(query,1,"value"),integer_expression(100000));
    NativeQueryBlock operation;operation.kind=kind;operation.left=1;operation.right=2;operation.output_schema=left.output_schema;
    query.native_blocks={left,right,operation};query.native_root=3;return query;
}

// Existing native SUM return bridge, across positional UNION ALL. Ordinary
// columns and HUGEINT/public NUMERIC slots use the native set-type binder.
// Profiles 4/5 keep internal nested consumers; 7 explicitly casts ordinary keys.
inline NativeQuery union_native_bridge_query(const TableDefinition &source,unsigned profile) {
    auto query=scan_query_fixture("union_bridge",source);
    auto &block=query.native_blocks[0];
    NativeQueryWindow sum;sum.function="sum";sum.type={LogicalTypeId::Decimal,38,0};
    sum.arguments={query_column(query,1,"value")};
    if(profile!=9)sum.partitions={query_column(query,1,"grp")};
    sum.end=NativeWindowBoundary::UnboundedFollowing;block.windows={sum};
    BoundExpression marker{ExpressionKind::Scalar,sum.type,true};marker.name="__lemo_native_window";marker.integer=1;
    query_outputs(query,{{"g",query_column(query,1,"grp")},{"w",std::make_shared<const BoundExpression>(marker)}});
    auto left=block;left.parent=3;auto right=left;
    right.filter=comparison_expression(">",query_column(query,1,"value"),integer_expression(profile==8?100000:15));
    if(profile==1 || profile==2 || profile==3 || profile==6) {
        auto &raw=profile==2?left:right;raw.windows.clear();
        auto value=profile==3?null_expression({LogicalTypeId::BigInt}):query_column(query,1,"value");
        if(profile==6)value=cast_expression(value,{LogicalTypeId::Decimal,38,0});
        raw.projections.back().expression=value;raw.output_schema.back().type=value->type;raw.output_schema.back().nullable=value->nullable;
    }
    if(profile==10) { // Consistent provisional descriptors, invalid native/public return pair.
        right.output_schema.back().type={LogicalTypeId::BigInt};right.windows[0].type={LogicalTypeId::BigInt};
        auto value=*right.projections.back().expression;value.type={LogicalTypeId::BigInt};
        right.projections.back().expression=std::make_shared<const BoundExpression>(std::move(value));
    }
    NativeQueryBlock operation;operation.kind=NativeQueryKind::UnionAll;operation.left=1;operation.right=2;operation.output_schema=block.output_schema;
    if(profile==7) {
        for(auto *branch:{&left,&right}) {
            branch->projections[0].expression=cast_expression(branch->projections[0].expression,{LogicalTypeId::Double});
            branch->output_schema[0].type={LogicalTypeId::Double};
        }
        operation.output_schema[0].type={LogicalTypeId::Double};
    }
    query.native_blocks={left,right,operation};query.native_root=3;
    if(profile==4) {
        query.native_blocks[2].parent=5;
        auto third=left;third.parent=5;query.native_blocks.push_back(third);
        auto outer=operation;outer.left=3;outer.right=4;query.native_blocks.push_back(outer);query.native_root=5;
    } else if(profile==5) {
        query.native_blocks[2].parent=4;
        NativeQueryBlock outer;outer.inputs={{0,3,"united",operation.output_schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
        const auto group=bind_column(1,"united",operation.output_schema,"g"),value=bind_column(1,"united",operation.output_schema,"w");
        // The PG descriptor declares the public NUMERIC slot. Give the
        // native binder the actual operands before any fixture-side coercion.
        outer.filter=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare,{LogicalTypeId::Boolean},true,0,0,{},">",0,{value,integer_expression(10)}});
        outer.projections={{"w",value},{"g",group},{"again",value}};
        outer.output_schema={{1,"w",sum.type,true},{2,"g",{LogicalTypeId::BigInt},true},{3,"again",sum.type,true}};
        query.native_blocks.push_back(outer);query.native_root=4;
    }
    return query;
}

// UNION ALL native payload -> ordinary Aggregate/HAVING. Profiles:
// 0 grouped; 1 global; 2 mixed BIGINT; 3 nested Union; 4 typed NULL side;
// 5 empty side; 6 empty/global; 7 all-NULL payload; 8 HAVING removes all;
// 9 Single Window branches (their Union is not Single); 10 empty/grouped.
inline NativeQuery union_aggregate_consumer_query(const TableDefinition &source,unsigned profile) {
    auto query=union_native_bridge_query(source,profile==2?1:profile==3?4:profile==4?3:profile==5?8:profile==9?9:0);
    if(profile==6 || profile==10)for(size_t i:{size_t(0),size_t(1)})
        query.native_blocks[i].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
    if(profile==7)for(size_t i:{size_t(0),size_t(1)})
        query.native_blocks[i].windows[0].arguments={null_expression({LogicalTypeId::BigInt})};
    const auto child=query.native_root;
    const auto schema=query.native_blocks[child-1].output_schema;
    query.native_blocks[child-1].parent=uint32_t(query.native_blocks.size()+1);
    NativeQueryBlock outer;outer.inputs={{0,child,"united",schema}};
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;outer.aggregation=true;
    const auto g=bind_column(1,"united",schema,"g"),w=bind_column(1,"united",schema,"w");
    if(profile!=1 && profile!=6)outer.groups={g};
    const LogicalType wide{LogicalTypeId::Decimal,38,0},bigint{LogicalTypeId::BigInt};
    outer.aggregates={{"sum",wide,{w},false,{}},{"max",wide,{w},false,{}},
        {"count",bigint,{w},false,{}},{"count_star",bigint,{},false,{}}};
    const auto total=aggregate_reference(wide,1,true),maximum=aggregate_reference(wide,2,true),
        nonnull=aggregate_reference(bigint,3,false),rows=aggregate_reference(bigint,4,false);
    if(!outer.groups.empty())outer.projections.push_back({"g",g});
    outer.projections.insert(outer.projections.end(),{{"total",total},{"maximum",maximum},{"nonnull",nonnull},{"n",rows}});
    outer.having=profile==6?comparison_expression("=",rows,integer_expression(0)):
        profile==7 || profile==10?comparison_expression(">",rows,integer_expression(0)):
        profile==8?comparison_expression(">",rows,integer_expression(100000)):
        std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Compare,{LogicalTypeId::Boolean},true,0,0,{},">",0,{maximum,integer_expression(1)}});
    for(const auto &projection:outer.projections)outer.output_schema.push_back({uint32_t(outer.output_schema.size()+1),
        projection.name,projection.expression->type,projection.expression->nullable});
    query.native_blocks.push_back(std::move(outer));query.native_root=uint32_t(query.native_blocks.size());
    return query;
}

// UNION ALL -> upper Window. 0 grouped whole; 1 global whole;
// 2 mixed BIGINT; 3 nested; 4 typed NULL side; 5 empty side; 6 both empty;
// 7 all-NULL payload; 8 global RANGE peers; 9 two Single Window branches;
// 10 global RANK/DENSE_RANK; 11 ROW_NUMBER/ROWS COUNT with a whole MAX.
inline NativeQuery union_window_consumer_query(const TableDefinition &source,unsigned profile) {
    auto query=union_native_bridge_query(source,profile==2?1:profile==3?4:profile==4?3:profile==5?8:profile==9?9:0);
    if(profile==6)for(size_t i:{size_t(0),size_t(1)})
        query.native_blocks[i].filter=comparison_expression("=",integer_expression(0),integer_expression(1));
    if(profile==7)for(size_t i:{size_t(0),size_t(1)})
        query.native_blocks[i].windows[0].arguments={null_expression({LogicalTypeId::BigInt})};
    const auto child=query.native_root;
    const auto schema=query.native_blocks[child-1].output_schema;
    query.native_blocks[child-1].parent=uint32_t(query.native_blocks.size()+1);
    NativeQueryBlock outer;outer.inputs={{0,child,"united",schema}};
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
    const auto g=bind_column(1,"united",schema,"g"),w=bind_column(1,"united",schema,"w");
    outer.projections={{"g",g}};
    if(profile!=11)outer.projections.push_back({"w",w});
    const auto append=[&](const std::string &name,const LogicalType &type,bool nullable,bool prefix) {
        NativeQueryWindow window;window.function=name;window.type=type;
        if(name=="sum" || name=="max" || name=="count")window.arguments={w};
        if((profile!=1 && profile<8) || profile==9)window.partitions={g};
        if(prefix) {
            window.order={{g,false,true}};window.end=NativeWindowBoundary::CurrentRow;
            window.frame_unit=profile==8?NativeWindowFrameUnit::Range:NativeWindowFrameUnit::Rows;
        } else window.end=NativeWindowBoundary::UnboundedFollowing;
        outer.windows.push_back(window);
        BoundExpression marker{ExpressionKind::Scalar,type,nullable};marker.name="__lemo_native_window";
        marker.integer=int64_t(outer.windows.size());
        outer.projections.push_back({"o"+std::to_string(outer.windows.size()),std::make_shared<const BoundExpression>(marker)});
    };
    if(profile==10) {
        append("rank",{LogicalTypeId::BigInt},false,true);append("dense_rank",{LogicalTypeId::BigInt},false,true);
    } else if(profile==11) {
        // Keep HUGEINT live, but project only peer-invariant MAX alongside
        // ROW_NUMBER/COUNT. No expected row-number assignment within a tie.
        append("max",{LogicalTypeId::Decimal,38,0},true,false);
        append("row_number",{LogicalTypeId::BigInt},false,true);append("count_star",{LogicalTypeId::BigInt},false,true);
    } else {
        append("sum",{LogicalTypeId::Decimal,38,0},true,profile==8);
        append("max",{LogicalTypeId::Decimal,38,0},true,profile==8);
        append("count",{LogicalTypeId::BigInt},false,profile==8);
        append("count_star",{LogicalTypeId::BigInt},false,profile==8);
    }
    for(const auto &projection:outer.projections)outer.output_schema.push_back({uint32_t(outer.output_schema.size()+1),
        projection.name,projection.expression->type,projection.expression->nullable});
    query.native_blocks.push_back(std::move(outer));query.native_root=uint32_t(query.native_blocks.size());
    return query;
}

// Existing derived-block contract; no SQL parsing or second planner.
// 0 both Window; 1/8 one side; 2 complete Single; 3 composite tuple;
// 4 unrelated Join key (real new Exchange); 5/10 empty runtime side;
// 6 alias/reorder; 7 SUM payload; 9 residual ON in candidate-pair domain.
inline NativeQuery window_join_consumer_query(const TableDefinition &source,unsigned profile,NativeJoinKind kind) {
    auto query=scan_query_fixture("window_join",source);
    auto inner=query.native_blocks[0];inner.parent=3;
    if(profile==6) {
        inner.projections={inner.projections[2],inner.projections[1],inner.projections[0]};
        inner.projections[2].name="route";
        inner.output_schema.clear();
        for(const auto &projection:inner.projections)inner.output_schema.push_back({uint32_t(inner.output_schema.size()+1),
            projection.name,projection.expression->type,projection.expression->nullable});
    }
    NativeQueryWindow window;window.function=profile==7?"sum":"row_number";
    window.type=profile==7?LogicalType{LogicalTypeId::Decimal,38,0}:LogicalType{LogicalTypeId::BigInt};
    if(profile!=2)window.partitions={query_column(query,1,"grp")};
    if(profile==3)window.partitions.push_back(query_column(query,1,"key"));
    if(profile==7) {window.arguments={query_column(query,1,"value")};window.end=NativeWindowBoundary::UnboundedFollowing;}
    else window.order={{query_column(query,1,"grp"),false,true},{query_column(query,1,"key"),false,true},
        {query_column(query,1,"value"),false,true}};
    inner.windows={window};
    BoundExpression marker{ExpressionKind::Scalar,window.type,profile==7};marker.name="__lemo_native_window";marker.integer=1;
    inner.projections.push_back({"w",std::make_shared<const BoundExpression>(marker)});
    inner.output_schema.push_back({uint32_t(inner.output_schema.size()+1),"w",window.type,profile==7});
    NativeQueryBlock outer;outer.inputs={{0,1,"l",inner.output_schema},{0,2,"r",inner.output_schema}};
    const auto route=profile==6?"route":"grp";
    const auto column=[&](uint32_t side,const std::string &name){return bind_column(side,side==1?"l":"r",inner.output_schema,name);};
    auto condition=comparison_expression("=",column(1,profile==4?"key":route),column(2,profile==4?"key":route));
    if(profile==3)condition=boolean_expression(ExpressionKind::And,{condition,comparison_expression("=",column(1,"key"),column(2,"key"))});
    if(profile==9)condition=boolean_expression(ExpressionKind::And,{condition,comparison_expression("<",column(1,"w"),column(2,"w"))});
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,kind,condition}};outer.join_root=3;
    auto right=inner;
    if(profile==1 || profile==8) {
        auto &raw=profile==1?right:inner;raw.windows.clear();
        raw.projections.back().expression=query_column(query,1,"value");raw.output_schema.back().type={LogicalTypeId::BigInt};raw.output_schema.back().nullable=true;
        outer.inputs[profile==1?1:0].schema=raw.output_schema;
    }
    for(uint32_t side:{1u,2u})for(const auto &field:outer.inputs[side-1].schema) {
        auto expression=bind_column(side,side==1?"l":"r",outer.inputs[side-1].schema,field.name);
        const bool nullable=expression->nullable || kind==NativeJoinKind::Full || (side==1?kind==NativeJoinKind::Right:kind==NativeJoinKind::Left);
        if(nullable!=expression->nullable) {auto copy=*expression;copy.nullable=nullable;expression=std::make_shared<const BoundExpression>(std::move(copy));}
        outer.projections.push_back({std::string(side==1?"l_":"r_")+field.name,expression});
        outer.output_schema.push_back({uint32_t(outer.output_schema.size()+1),outer.projections.back().name,field.type,nullable});
    }
    if(profile==5 || profile==10) {
        auto &empty=profile==5?inner:right;
        // The marker is evaluated in a separate block, so this filter stays
        // above its Window and cannot be folded to an empty relation at binding.
        NativeQueryBlock filtered;filtered.parent=4;filtered.inputs={{0,profile==5?1u:2u,"ranked",empty.output_schema}};
        filtered.joins={{1,0,0,NativeJoinKind::Inner,{}}};filtered.join_root=1;
        filtered.filter=comparison_expression(">",bind_column(1,"ranked",empty.output_schema,"w"),integer_expression(100000));
        for(const auto &field:empty.output_schema)filtered.projections.push_back({field.name,bind_column(1,"ranked",empty.output_schema,field.name)});
        filtered.output_schema=empty.output_schema;
        inner.parent=profile==5?3:4;
        right.parent=profile==10?3:4;
        outer.inputs[profile==5?0:1].query=3;
        query.native_blocks={inner,right,filtered,outer};
    } else query.native_blocks={inner,right,outer};
    query.native_root=uint32_t(query.native_blocks.size());return query;
}

// UNION ALL -> ordinary SHJ/SMJ. 0 both Union; 1/2 one raw side;
// 3 mixed branch; 4 nested; 5 typed NULL; 6/7 empty left/right;
// 8 Single Window branches; 9 composite keys; 10 reordered/aliased left;
// 11 residual ON in the candidate-pair domain.
inline NativeQuery union_join_consumer_query(const TableDefinition &source,unsigned profile,NativeJoinKind kind) {
    const auto united=[&](unsigned bridge,bool empty) {
        auto query=union_native_bridge_query(source,bridge);
        for(auto &block:query.native_blocks) {
            if(!block.left && !block.right) {
                const auto k=query_column(query,1,"key");
                block.projections.push_back({"k",k});
                if(empty)block.filter=comparison_expression(">",query_column(query,1,"value"),integer_expression(100000));
                block.output_schema.push_back({3,"k",k->type,k->nullable});
            } else block.output_schema.push_back({3,"k",{LogicalTypeId::BigInt},source.schema[1].nullable});
        }
        return query;
    };
    const auto raw=[&] {
        auto query=scan_query_fixture("union_bridge",source);
        query_outputs(query,{{"g",query_column(query,1,"grp")},{"w",query_column(query,1,"value")},
            {"k",query_column(query,1,"key")}});return query;
    };
    auto left=profile==2?raw():united(profile==3?1:profile==4?4:profile==8?9:0,profile==6);
    auto right=profile==1?raw():united(profile==5?3:profile==8?9:0,profile==7);

    if(profile==10) {
        const auto child=left.native_root;auto schema=left.native_blocks[child-1].output_schema;
        NativeQueryBlock projected;projected.inputs={{0,child,"reordered",schema}};
        projected.joins={{1,0,0,NativeJoinKind::Inner,{}}};projected.join_root=1;
        for(const auto &name:{"w","k","g"}) {
            const auto value=bind_column(1,"reordered",schema,name);
            projected.projections.push_back({std::string(name)=="g"?"route":name,value});
            projected.output_schema.push_back({uint32_t(projected.output_schema.size()+1),projected.projections.back().name,value->type,value->nullable});
        }
        left.native_blocks[child-1].parent=uint32_t(left.native_blocks.size()+1);
        left.native_blocks.push_back(std::move(projected));left.native_root=uint32_t(left.native_blocks.size());
    }
    const auto offset=uint32_t(left.native_blocks.size()),right_root=right.native_root+offset;
    for(auto &block:right.native_blocks) {
        if(block.parent)block.parent+=offset;
        if(block.left)block.left+=offset;
        if(block.right)block.right+=offset;
        for(auto &input:block.inputs)if(input.query)input.query+=offset;
    }
    const auto left_schema=left.native_blocks[left.native_root-1].output_schema;
    const auto right_schema=right.native_blocks[right.native_root-1].output_schema;
    left.native_blocks.insert(left.native_blocks.end(),right.native_blocks.begin(),right.native_blocks.end());
    NativeQueryBlock outer;outer.inputs={{0,left.native_root,"l",left_schema},{0,right_root,"r",right_schema}};
    const auto column=[&](uint32_t side,const std::string &name) {
        auto value = bind_column(side, side == 1 ? "l" : "r", outer.inputs[side - 1].schema, name);
        const bool extended = kind == NativeJoinKind::Full ||
            (side == 1 ? kind == NativeJoinKind::Right : kind == NativeJoinKind::Left);
        if (!extended || value->nullable) return value;
        auto copy = *value;
        copy.nullable = true;
        return std::make_shared<const BoundExpression>(std::move(copy));
    };
    auto condition=comparison_expression("=",column(1,profile==10?"route":"g"),column(2,"g"));
    if(profile==9 || profile==10)condition=boolean_expression(ExpressionKind::And,
        {condition,comparison_expression("=",column(1,"k"),column(2,"k"))});
    if(profile==11)condition=boolean_expression(ExpressionKind::And,
        {condition,comparison_expression("<",column(1,"w"),column(2,"w"))});
    outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,kind,condition}};outer.join_root=3;
    for(uint32_t side:{1u,2u})for(const auto &field:outer.inputs[side-1].schema) {
        const auto value = column(side, field.name);
        outer.projections.push_back({std::string(side==1?"l_":"r_")+field.name,value});
        outer.output_schema.push_back({uint32_t(outer.output_schema.size()+1),outer.projections.back().name,field.type,value->nullable});
    }
    const auto root=uint32_t(left.native_blocks.size()+1);
    left.native_blocks[left.native_root-1].parent=root;left.native_blocks[right_root-1].parent=root;
    left.native_blocks.push_back(std::move(outer));left.native_root=root;return left;
}

// SUM remains payload: only existing BIGINT keys qualify for ordering.
// Hidden sort keys and the final public bridge retain their own scopes.
inline NativeQuery window_terminal_bridge_query(const TableDefinition &source,unsigned mode) {
    auto query=scan_query_fixture("window_terminal",source);
    auto &block=query.native_blocks[0];const auto key=query_column(query,1,source.schema[0].name);
    NativeQueryWindow sum;sum.function="sum";sum.type={LogicalTypeId::Decimal,38,0};
    sum.arguments={query_column(query,1,source.schema[1].name)};sum.partitions={key};
    sum.end=NativeWindowBoundary::UnboundedFollowing;block.windows={sum};
    BoundExpression slot{ExpressionKind::Scalar,sum.type,true};slot.name="__lemo_native_window";slot.integer=1;
    const auto value=std::make_shared<const BoundExpression>(std::move(slot));
    query_outputs(query,{{"k",key},{"s",value}});
    const auto raw=query_column(query,1,source.schema[1].name);
    block.order=mode==1?decltype(block.order){{raw,false,true}}:
        mode==2?decltype(block.order){{key,false,true},{raw,false,true}}:
        mode==3?decltype(block.order){{raw,false,true},{key,false,true}}:
            decltype(block.order){{key,false,true}};
    block.has_slice=true;block.limit=3;return query;
}

} // namespace lemo::test
