#include "lemo/catalyst/expressions/coalesce.hpp"
#include "../shared/native_sample.hpp"
#include <duckdb/common/random_engine.hpp>
#include <duckdb/main/client_context.hpp>
#include <cstring>
#include "lemo/common/compilation_diagnostic.hpp"
#include "catalyst_query_builder.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "catalyst_integer_series.hpp"
#include "catalyst_lateral_read.hpp"
#include "lemo/catalyst/analysis/resolve_with_cte.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include <duckdb/main/connection.hpp>
#include <unordered_map>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <map>
#include <limits>
#include <set>

namespace lemo::catalyst_ingress_detail {

c::LogicalPlan::Ptr Builder::build(const native_query_detail::CheckedRead &checked) {
    const auto &query = checked.query();
    const auto *relations = bound_relations(query);
    require(relations, "Catalyst ingress fixed relations are missing");
    for (const auto &relation : *relations)
        require(bindings_.relations.emplace(relation.id, &relation).second, "Catalyst ingress duplicate relation ID");
    return align_public_result(query.native_blocks.at(query.native_root-1),build_block(query,query.native_root));
}

void Builder::consume_entries(size_t count) {
    require(count<=100000-bindings_.expanded_entries,"Catalyst ingress expanded query entry budget");
    bindings_.expanded_entries+=count;
}

c::LogicalPlan::Ptr Builder::build_block(const NativeQuery &query,uint32_t id) {
    return lemo::diagnose_compilation("lp.construct",__FILE__,__LINE__,[&] { return "block_id="+std::to_string(id)+" blocks="+std::to_string(query.native_blocks.size()); },[&]() -> c::LogicalPlan::Ptr {
    auto access = execution::CurrentAccess::get();
    require(id && id<=query.native_blocks.size(),"Catalyst ingress query block ID is missing");
    // Shared descriptors expand per occurrence, allocating independent IDs.
    // Account for schema/LP entries and scalar visits together so a compact
    // input DAG cannot expand unboundedly before the next admission check.
    const auto &block=query.native_blocks[id-1];
    query_=&query; block_id_=id;
    size_t local_entries=1+block.output_schema.size()*3+block.joins.size();
    for (const auto &input:block.inputs) local_entries+=input.schema.size()+1;
    consume_entries(local_entries);
    require(!block.project_set || block.kind==NativeQueryKind::Select,
        "Catalyst ingress ProjectSet requires a SELECT owner");
    if (block.kind!=NativeQueryKind::Select) return wrap_ctes(build_set(query,block));
    // FROM occurrences remain independent; only an expression subquery
    // receives the explicit lexical outer scope assembled below.
    require(block.aggregation || (block.groups.empty() && block.aggregates.empty()),
        "Catalyst ingress aggregate descriptors require an Aggregate scope");
    require(!block.having || block.aggregation,
        "Catalyst ingress HAVING requires the PG aggregate scope");
    if (!block.grouping_sets.empty()) require(block.aggregation,
        "Catalyst ingress GROUPING SETS requires an Aggregate scope");
    std::map<uint32_t,c::LogicalPlan::Ptr> inputs;
    const auto make_input=[&](uint32_t occurrence,const c::LogicalPlan::Attributes &prefix,bool left_lateral_rhs=false) -> c::LogicalPlan::Ptr {
        require(occurrence && occurrence<=block.inputs.size(),"Catalyst ingress join leaf input is missing");
        const auto &input=block.inputs[occurrence-1];
        c::LogicalPlan::Ptr child;
        if(input.kind==NativeQueryInputKind::RecursiveReference) {
            child=recursive_input(input);
        } else if (input.kind==NativeQueryInputKind::Values) {
            child=values(input);
        } else if (input.kind==NativeQueryInputKind::IntegerSeries) {
            if(!input.additional_generators.empty()){
                NativeQueryProjectSet set{*input.generator,NativeQueryProjectSetPhase::AfterWindow,input.additional_generators};
                set.generator.ordinality=false; // The raw input owns the one combined public ordinal.
                const auto schema = decode_duckdb_schema(input.schema);
                child=parallel_integer_series(set,input.lateral?prefix:c::LogicalPlan::Attributes{},true,&schema);
            }else child=input.lateral?lateral_ordinal_series(input,prefix,left_lateral_rhs):integer_series(input);
        } else if (input.query) {
            require(!input.source && input.query<id,"Catalyst ingress derived input must precede its owner");
            // No name lookup or parent-scope reuse: the child allocates its
            // own scan/output/aggregate identities, including repeated refs.
            Builder nested(connection_,read_builder_,bindings_,inline_values_);
            nested.outer_=outer_;nested.recursive_scopes_=recursive_scopes_;
            // Non-LATERAL FROM cannot capture this block's input fields,
            // but ancestors remain reachable through their real parent IDs.
            nested.outer_.push_back({this,block_id_,input.lateral?prefix:c::LogicalPlan::Attributes{}});
            child=query.native_blocks[input.query-1].is_cte_definition()?materialized_input(query,input.query):
                nested.build_block(query,input.query);
        } else {
            const auto found = bindings_.relations.find(input.source);
            require(found != bindings_.relations.end(), "Catalyst ingress fixed source ID is missing");
            auto relation = *found->second;
            require(input.schema == relation.definition.schema, "Catalyst ingress input schema disagrees with fixed source");
            if (bindings_.fixed) {
                const auto source = bindings_.fixed->find(relation.table);
                if (source != bindings_.fixed->end())
                    relation.definition.parquet_read_schema = source->second.parquet_read_schema;
            }
            auto table = c::NodeFactory<NativeQueryTable>::make(access, std::move(relation), read_builder_);
            child=c::DataSourceRelation::create(access, table);
        }
        if(input.sample) {
            const auto controls=native_query_detail::bind_sample_controls(connection_,*input.sample);
            // DuckDB owns the default seed. Store it once in this actual LP;
            // descriptor/cache and schema-only binding never draw randomness.
            uint64_t bits=controls.seed?*controls.seed:d::RandomEngine::Get(*connection_.context).NextRandomInteger();
            int64_t seed;static_assert(sizeof(seed)==sizeof(bits));std::memcpy(&seed,&bits,sizeof(seed));
            child=c::NodeFactory<c::Sample>::make(access,0.0,controls.percentage/100.0,false,seed,child);
            consume_entries(1);
        }
        c::LogicalPlan::Ptr plan=c::NodeFactory<c::SubqueryAlias>::make(access, input.alias,child);
        const auto output=plan->output();require(output.size()==input.schema.size(),"Catalyst ingress input output size");
        for (size_t i=0;i<output.size();++i) {
            // Derived fields inherit the child's actual bound type. PG's
            // schema still supplies positional IDs, names and scope only.
            if (!input.query && input.kind!=NativeQueryInputKind::RecursiveReference)
                require(output[i]->data_type().EqualsIncludingCollation(decode_duckdb_type(input.schema[i].type)),
                    "Catalyst ingress input type disagrees with its bound schema");
            require(attributes_.emplace(std::make_pair(occurrence,input.schema[i].id),output[i]).second,
                "Catalyst ingress duplicate source occurrence");
        }
        require(inputs.emplace(occurrence,plan).second,"Catalyst ingress duplicate input occurrence");
        return plan;
    };
    c::LogicalPlan::Ptr root;
    if (block.joins.empty()) {
        require(block.inputs.size()<=1,"Catalyst ingress multiple inputs require an explicit join tree");
        root=block.inputs.empty()?c::NodeFactory<c::OneRowRelation>::make(access):make_input(1,{});
    } else {
        std::vector<bool> lateral(block.joins.size()+1);
        for(size_t i=0;i<block.joins.size();++i) {
            const auto &join=block.joins[i];
            lateral[i+1]=join.source?block.inputs.at(join.source-1).lateral:lateral.at(join.left)||lateral.at(join.right);
        }
        std::function<c::LogicalPlan::Ptr(uint32_t,const c::LogicalPlan::Attributes &)> build_join;
        build_join=[&](uint32_t index,const c::LogicalPlan::Attributes &prefix) -> c::LogicalPlan::Ptr {
            const auto &join=block.joins.at(index-1);
            if(join.source)return make_input(join.source,prefix);
            auto left=build_join(join.left,prefix);
            auto right_scope=prefix;const auto left_output=left->output();
            right_scope.insert(right_scope.end(),left_output.begin(),left_output.end());
            const auto &right_node=block.joins.at(join.right-1);
            auto right=join.kind==NativeJoinKind::Left && right_node.source ?
                make_input(right_node.source,right_scope,true) : build_join(join.right,right_scope);
            auto visible=left_output;const auto right_output=right->output();
            visible.insert(visible.end(),right_output.begin(),right_output.end());
            std::optional<c::Expression::Ptr> condition;
            if(join.condition) {condition=scalar(join.condition,visible);require((*condition)->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress join condition is not BOOLEAN");}
            const char *kind=nullptr;switch(join.kind) {case NativeJoinKind::Inner:kind="inner";break;case NativeJoinKind::Left:kind="left";break;case NativeJoinKind::Right:kind="right";break;case NativeJoinKind::Full:kind="full";break;}
            require(kind,"Catalyst ingress unknown join kind");
            if(lateral.at(join.right)) {
                // Nested subqueries may hide an external capture in their
                // own plan. Collect real OuterReferences recursively, keeping
                // only the external fields visible at this lateral boundary.
                auto eligible=right_scope;
                for(const auto &scope:outer_)eligible.insert(eligible.end(),scope.visible.begin(),scope.visible.end());
                const auto captures=native_read_detail::lateral_captures(right,eligible,left_output);
                if(join.kind==NativeJoinKind::Inner || join.kind==NativeJoinKind::Left) {
                    consume_entries(1);
                    return c::NodeFactory<c::LateralJoin>::make(access,left,
                        c::NodeFactory<c::LateralSubquery>::make(access,right,captures),c::JoinType::parse(kind),condition);
                }
                require(std::none_of(captures.begin(),captures.end(),[&](const auto &capture) {
                    return capture->references().intersect(c::AttributeSet::from_expressions(
                        c::Expression::Children(left_output.begin(),left_output.end()))).size()!=0;
                }),"Catalyst ingress correlated LATERAL requires INNER or LEFT JOIN");
            }
            return c::NodeFactory<c::Join>::make(access,left,right,c::JoinType::parse(kind),condition);
        };
        root=build_join(block.join_root,{});
        require(inputs.size()==block.inputs.size(),"Catalyst ingress join root does not cover all inputs");
    }
    if (block.filter) { auto filter=scalar(block.filter,root->output());require(filter->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress filter is not BOOLEAN");root=c::NodeFactory<c::Filter>::make(access, filter,root); }
    for(size_t layer=0;layer<block.project_set_size();++layer)if(block.project_set_at(layer).phase==NativeQueryProjectSetPhase::BeforeGroup)root=project_set(block.project_set_at(layer),root);
    if (block.aggregation) root=aggregate(block,root);
    if (block.having) {
        // PG has already placed aggregate references in bound result slots.
        // Only aggregate outputs are visible here, never its raw input fields.
        auto condition=scalar(block.having,root->output());
        require(condition->data_type()==d::LogicalType::BOOLEAN,"Catalyst ingress HAVING condition is not BOOLEAN");
        root=c::NodeFactory<c::Filter>::make(access,std::move(condition),root);
    }
    for(size_t layer=0;layer<block.project_set_size();++layer)if(block.project_set_at(layer).phase==NativeQueryProjectSetPhase::BeforeWindow)root=project_set(block.project_set_at(layer),root);
    if (!block.windows.empty()) root=window(block,root);
    for(size_t layer=0;layer<block.project_set_size();++layer)if(block.project_set_at(layer).phase==NativeQueryProjectSetPhase::AfterWindow)root=project_set(block.project_set_at(layer),root);
    const bool after_order=block.has_project_set_phase(NativeQueryProjectSetPhase::AfterOrder);
    if(after_order)root=ordered_project_set(block,root);
    std::vector<execution::PlanningBorrow<const c::NamedExpression>> projections;
    require(block.projections.size()==block.output_schema.size(),"Catalyst ingress output arity mismatch");
    for (size_t i=0;i<block.projections.size();++i) {
        const auto &projection=block.projections[i];
        auto value=scalar(projection.expression,root->output());
        require(projection.name==block.output_schema[i].name,"Catalyst ingress output name mismatch");
        projections.push_back(c::NodeFactory<c::Alias>::make(access, value,projection.name));
    }
    auto project=c::NodeFactory<c::Project>::make(access, std::move(projections),root);
    c::LogicalPlan::Ptr result;
    if(after_order) {
        // Only the terminal view is needed; do not copy input VALUES/blocks.
        NativeQueryBlock final_block;final_block.order=block.order;final_block.projections=block.projections;
        final_block.has_slice=block.has_slice;final_block.limit=block.limit;final_block.offset=block.offset;final_block.with_ties=block.with_ties;
        final_block.limit_expression=block.limit_expression;final_block.offset_expression=block.offset_expression;
        result=terminal(final_block,project); // DISTINCT ON already selected seed rows.
    } else result=terminal(block,project);
    return wrap_ctes(check_block_output(block,result));
    });
}

c::LogicalPlan::Ptr Builder::project_set(const NativeQueryProjectSet &set,const c::LogicalPlan::Ptr &child) {
    auto access=execution::CurrentAccess::get();
    if(!set.additional_generators.empty())return parallel_project_set(set,child);
    require(!set.generator.ordinality,"Catalyst ingress ProjectSet requires a non-ordinal series");
    const auto input=child->output();CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(input));
    c::Expression::Children arguments;
    for(const auto &descriptor:{set.generator.start,set.generator.end,set.generator.step}) {
        auto argument = series_argument(descriptor, input);
        require(!argument->type_annotations() && (argument->data_type()==d::LogicalType::INTEGER || argument->data_type()==d::LogicalType::BIGINT),
            "Catalyst ingress ProjectSet arguments require their actual INTEGER/BIGINT domain");
        if(argument->data_type()!=d::LogicalType::BIGINT) {
            consume_entries(1);argument=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,argument,d::LogicalType::BIGINT));
        }
        arguments.push_back(argument);
    }
    const auto generator=bind_integer_series_generator(connection_,std::move(arguments),false,false,true);
    const auto generated=c::NodeFactory<c::AttributeReference>::make(access,"__native_series_value",d::LogicalType::BIGINT,false);
    auto seed = child;
    std::vector<int32_t> unrequired;
    if (access.cast<const c::OneRowRelation>(child) && inline_values_) {
        consume_entries(3);
        const auto witness = c::NodeFactory<c::AttributeReference>::make(access,"series_seed",d::LogicalType::BIGINT,false);
        seed = materialize_constants({witness},{{c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1))}});
        unrequired.push_back(0);
    }
    consume_entries(3);
    c::LogicalPlan::Ptr result=c::NodeFactory<c::Generate>::make(access,generator,std::move(unrequired),false,
        std::optional<std::string>{},c::LogicalPlan::Attributes{generated},seed);
    c::AttributePtr output=generated;
    const auto result_type = decode_duckdb_type(set.generator.type);
    if (result_type == d::LogicalType::INTEGER) {
        const auto converted=CatalystExpressionCompiler(connection_,c::AttributeSeq(result->output())).bind_cast(
            c::NodeFactory<c::Cast>::make(access,generated,d::LogicalType::INTEGER));
        const auto alias=c::NodeFactory<c::Alias>::make(access,converted,"__native_series_integer");
        c::Project::ProjectList outputs(input.begin(),input.end());outputs.push_back(alias);
        consume_entries(3);result=c::NodeFactory<c::Project>::make(access,std::move(outputs),result);output=alias->to_attribute();
    } else require(result_type == d::LogicalType::BIGINT,"Catalyst ingress ProjectSet result domain");
    series_slots_.push_back(output);
    return result;
}

c::LogicalPlan::Ptr Builder::parallel_project_set(const NativeQueryProjectSet &set,const c::LogicalPlan::Ptr &child) {
    auto access=execution::CurrentAccess::get();
    const auto input=child->output();const auto zipped=parallel_integer_series(set,input,false);
    const auto outputs=zipped->output();series_slots_.insert(series_slots_.end(),outputs.begin(),outputs.end());
    auto eligible=input;for(const auto &scope:outer_)eligible.insert(eligible.end(),scope.visible.begin(),scope.visible.end());
    const auto captures=native_read_detail::lateral_captures(zipped,eligible,input);
    consume_entries(3);
    return c::NodeFactory<c::LateralJoin>::make(access,child,c::NodeFactory<c::LateralSubquery>::make(access,zipped,captures),c::JoinType::parse("inner"),std::optional<c::Expression::Ptr>{});
}

c::LogicalPlan::Ptr Builder::parallel_integer_series(const NativeQueryProjectSet &set,const c::LogicalPlan::Attributes &input,
        bool expose_ordinal,const DuckDBSchema *schema) {
    auto access=execution::CurrentAccess::get();
    require(set.size()>1 && set.size()<=32 && (!schema || schema->size()==set.size()+size_t(expose_ordinal)),"Catalyst parallel integer input dimensions");
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(input));
    c::LogicalPlan::Ptr zipped;c::Expression::Ptr ordinal;
    c::LogicalPlan::Attributes values;
    for(size_t slot=0;slot<set.size();++slot) {
        const auto &description=set.at(slot);require(!description.ordinality,"target SRF cannot expose ordinality");
        c::Expression::Children arguments;
        for(const auto &descriptor:{description.start,description.end,description.step}) {
            auto argument = series_argument(descriptor, input);
            require(!argument->type_annotations() && (argument->data_type()==d::LogicalType::INTEGER || argument->data_type()==d::LogicalType::BIGINT),"parallel ProjectSet arguments require actual INTEGER/BIGINT");
            if(argument->data_type()!=d::LogicalType::BIGINT)argument=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,argument,d::LogicalType::BIGINT));
            argument=argument->transform_down([&](const c::Expression::Ptr &value)->std::optional<c::Expression::Ptr>{
                if(const auto field=access.cast<const c::Attribute>(value)){
                    require(std::any_of(input.begin(),input.end(),[&](const auto &visible){return visible->expr_id()==field->expr_id();}),"parallel ProjectSet escapes actual phase input");
                    return c::NodeFactory<c::OuterReference>::make(access,field);
                }
                return {};
            });
            arguments.push_back(argument);consume_entries(3);
        }
        const auto generator=bind_integer_series_generator(connection_,std::move(arguments),true);
        const auto value=c::NodeFactory<c::AttributeReference>::make(access,"__native_parallel_value_"+std::to_string(slot),d::LogicalType::BIGINT,false);
        const auto position=c::NodeFactory<c::AttributeReference>::make(access,"__native_parallel_ordinal_"+std::to_string(slot),d::LogicalType::BIGINT,false);
        c::LogicalPlan::Ptr branch=c::NodeFactory<c::Generate>::make(access,generator,std::vector<int32_t>{},false,std::optional<std::string>{},c::LogicalPlan::Attributes{value,position},c::NodeFactory<c::OneRowRelation>::make(access));
        if(!zipped){zipped=branch;ordinal=position;values.push_back(value);}
        else{
            auto visible=zipped->output();const auto right=branch->output();visible.insert(visible.end(),right.begin(),right.end());
            const auto condition=CatalystExpressionCompiler(connection_,c::AttributeSeq(visible)).bind_comparison(c::NodeFactory<c::EqualTo>::make(access,ordinal,position));
            zipped=c::NodeFactory<c::Join>::make(access,zipped,branch,c::JoinType::parse("full"),condition);
            const auto joined=zipped->output();
            const auto field=[&](const c::AttributePtr &original){for(const auto &candidate:joined)if(candidate->expr_id()==original->expr_id())return candidate;throw std::invalid_argument("parallel ProjectSet lost join field");};
            c::Project::ProjectList outputs;
            for(auto &old:values){old=field(old);outputs.push_back(old);}values.push_back(field(value));outputs.push_back(values.back());
            const auto prior=access.cast<const c::Attribute>(ordinal);require(bool(prior),"parallel ordinal must be materialized");
            const auto merged=c::NodeFactory<c::Alias>::make(access,c::NodeFactory<c::Coalesce>::make(access,c::Expression::Children{field(prior),field(position)}),"__native_parallel_position");
            outputs.push_back(merged);ordinal=merged->to_attribute();zipped=c::NodeFactory<c::Project>::make(access,std::move(outputs),zipped);
        }
        consume_entries(12);
    }
    // FullOuter owns NULL padding. Public INTEGER conversions occur afterwards.
    c::Project::ProjectList outputs;
    for(size_t slot=0;slot<values.size();++slot){c::Expression::Ptr value=values[slot];
        const auto target = decode_duckdb_type(set.at(slot).type);
        require((target == d::LogicalType::INTEGER || target == d::LogicalType::BIGINT) &&
                (!schema || target.EqualsIncludingCollation(schema->at(slot).type)),
            "Catalyst parallel series result domain");
        if (target == d::LogicalType::INTEGER)
            value = CatalystExpressionCompiler(connection_, c::AttributeSeq(zipped->output())).bind_cast(
                c::NodeFactory<c::Cast>::make(access, value, target));
        const auto alias=c::NodeFactory<c::Alias>::make(access,value,schema?schema->at(slot).name:"__native_parallel_result_"+std::to_string(slot));outputs.push_back(alias);consume_entries(3);
    }
    if(expose_ordinal){outputs.push_back(c::NodeFactory<c::Alias>::make(access,ordinal,schema?schema->back().name:"__native_parallel_ordinal"));consume_entries(1);}
    zipped=c::NodeFactory<c::Project>::make(access,std::move(outputs),zipped);
    return zipped;
}

c::LogicalPlan::Ptr Builder::ordered_project_set(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access=execution::CurrentAccess::get();
    require(block.project_set && !block.distinct,"Catalyst ingress AfterOrder ProjectSet cannot precede ordinary DISTINCT");
    const auto input=child->output();
    c::Project::ProjectList values(input.begin(),input.end());
    const auto materialize=[&](const Expression &descriptor) {
        for(const auto &key:materialized_terminal_keys_)if(same_group_descriptor(descriptor,key.first))return;
        const auto value=scalar(descriptor,input);
        require(value->deterministic(),"Catalyst ingress AfterOrder ProjectSet requires deterministic admitted sort keys");
        const auto alias=c::NodeFactory<c::Alias>::make(access,value,"__native_projectset_key_"+std::to_string(materialized_terminal_keys_.size()+1));
        consume_entries(2);values.push_back(alias);materialized_terminal_keys_.emplace_back(descriptor,alias->to_attribute());
    };
    for(const auto &key:block.order)materialize(key.expression);
    for(const auto &key:block.distinct_on)materialize(key);
    // Put materialized fields below an identity Project. Existing terminal
    // selection sees only real fields, including hidden keys; it cannot
    // reevaluate a key or mistake the public SRF projections for this layout.
    auto seed=c::NodeFactory<c::Project>::make(access,std::move(values),child);
    const auto fields=seed->output();
    const auto identity=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList(fields.begin(),fields.end()),seed);
    NativeQueryBlock before;before.order=block.order;before.distinct_on=block.distinct_on;
    consume_entries(2);
    auto result=terminal(before,identity);
    for(size_t layer=0;layer<block.project_set_size();++layer)if(block.project_set_at(layer).phase==NativeQueryProjectSetPhase::AfterOrder)result=project_set(block.project_set_at(layer),result);
    return result;
}

c::LogicalPlan::Ptr Builder::materialized_input(const NativeQuery &query,uint32_t id) {
    auto access=execution::CurrentAccess::get();
    const auto parent=query.native_blocks.at(id-1).parent;
    const auto owner_id=parent?parent:query.native_root;
    Builder *owner=block_id_==owner_id?this:nullptr;
    if(!owner)for(auto scope=outer_.rbegin();scope!=outer_.rend();++scope)
        if(scope->block==owner_id) {owner=scope->builder;break;}
    require(owner,"Catalyst ingress materialized CTE has no lexical owner");
    auto found=owner->materialized_ctes_.find(id);
    if(found==owner->materialized_ctes_.end()) {
        require(owner->building_ctes_.insert(id).second,"Catalyst ingress cyclic nonrecursive materialized CTE");
        // Build the body with its own field/slot state. The owning query's
        // inputs are invisible, but its lexical ancestors remain available.
        Builder definition(connection_,read_builder_,bindings_,inline_values_);
        definition.outer_=owner->outer_;definition.recursive_scopes_=owner->recursive_scopes_;
        if(query.native_blocks[id-1].recursive)definition.recursive_definition_id_=c::CTERelationDef::new_id();
        definition.outer_.push_back({owner,owner_id,{}});
        auto body=definition.build_block(query,id);
        // A CTE reference needs the resolved public schema immediately.
        // GROUPING is still unresolved until the native grouping rewrite.
        if (!body->resolved()) body=lower_native_grouping_sets(connection_,body);
        const auto cte=c::NodeFactory<c::CTERelationDef>::make(access,body,definition.recursive_definition_id_?*definition.recursive_definition_id_:c::CTERelationDef::new_id(),
            std::optional<c::CTERelationDef::OriginalPlanWithPredicates>{},false,query.native_blocks[id-1].materialized);
        found=owner->materialized_ctes_.emplace(id,cte).first;
        owner->building_ctes_.erase(id);
    }
    consume_entries(1+found->second->output().size());
    c::LogicalPlan::Attributes output;
    for(const auto &field:found->second->output())output.push_back(access.cast<const c::Attribute>(field->new_instance()));
    return c::NodeFactory<c::CTERelationRef>::make(access,found->second->id(),true,std::move(output),false);
}

c::LogicalPlan::Ptr Builder::wrap_ctes(c::LogicalPlan::Ptr plan) {
    if(materialized_ctes_.empty() && quantified_ctes_.empty())return plan;
    auto access=execution::CurrentAccess::get();
    c::WithCTE::Definitions definitions;
    // Native block IDs are postorder, so sibling dependencies precede users.
    for(const auto &entry:materialized_ctes_)definitions.push_back(entry.second);
    definitions.insert(definitions.end(),quantified_ctes_.begin(),quantified_ctes_.end());
    return c::NodeFactory<c::WithCTE>::make(access,plan,std::move(definitions));
}

c::LogicalPlan::Ptr Builder::check_block_output(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &plan) const {
    require(bool(plan),"Catalyst ingress query block produced no LP");
    const auto output=plan->output();
    require(output.size()==block.output_schema.size(),"Catalyst ingress query block output arity");
    for (size_t i=0;i<output.size();++i)
        require(output[i]->name()==block.output_schema[i].name,
            "Catalyst ingress query block output name disagrees with its PG declaration");
    return plan;
}

// The adapter checks provenance and declares the result. Set inputs
// carry the same declaration, but only the final projection casts it.
static bool wide_integer_export(const c::AttributePtr &attribute, const d::LogicalType &target) {
    const auto &type = attribute->data_type();
    return type == d::LogicalType::HUGEINT && !type.HasAlias() && !type.HasExtensionInfo() &&
        !attribute->type_annotations() && target == d::LogicalType::DECIMAL(38, 0);
}

c::LogicalPlan::Ptr Builder::align_public_result(const NativeQueryBlock &block, c::LogicalPlan::Ptr plan) {
    auto access = execution::CurrentAccess::get();
    const auto output = plan->output();
    std::optional<CatalystExpressionCompiler> compiler;
    c::Project::ProjectList projected;
    const auto append = [&](c::Expression::Ptr value) {
        const auto &field = block.output_schema[projected.size()];
        projected.push_back(c::NodeFactory<c::Alias>::make(access, value, field.name));
    };
    for (size_t i = 0; i < output.size(); ++i) {
        c::Expression::Ptr value = output[i];
        const auto target = decode_duckdb_type(block.output_schema[i].type);
        if (wide_integer_export(output[i], target)) {
            // Allocate output identities only when an export Project is needed.
            // Earlier columns still belong to the same public result, in order.
            if (!compiler) {
                compiler.emplace(connection_, c::AttributeSeq(output));
                projected.reserve(output.size());
                for (size_t j = 0; j < i; ++j) append(output[j]);
            }
            value = align_scalar_result(value, c::AnnotatedType(target), *compiler);
        }
        require(value->data_type().EqualsIncludingCollation(target),
            "Catalyst ingress expression type disagrees with PG output");
        if (compiler) append(value);
    }
    if (!compiler) return plan;
    return c::NodeFactory<c::Project>::make(access, std::move(projected), plan);
}

c::LogicalPlan::Ptr Builder::align_set_branch(const NativeQueryBlock &block,c::LogicalPlan::Ptr child,
        const std::vector<c::AnnotatedType> &native_targets) {
    auto access=execution::CurrentAccess::get();
    const auto output=child->output();
    require(output.size()==block.output_schema.size() && native_targets.size()==output.size(),"Catalyst ingress set branch width");
    std::optional<CatalystExpressionCompiler> compiler;
    c::Project::ProjectList projected;
    projected.reserve(output.size());
    for (size_t i=0;i<output.size();++i) {
        c::Expression::Ptr value=output[i];
        const auto &native=native_targets[i];
        const auto &target=native.native_type;
        // The native common type and merged annotations come from both
        // actual branch outputs, independently of PG's declared result type.
        if (!value->data_type().EqualsIncludingCollation(target) ||
                !(c::AnnotatedType(value->data_type(),value->type_annotations())==native)) {
            auto cast=c::NodeFactory<c::Cast>::make(access,value,target);
            cast=cast->with_target_annotations(native.annotations);
            if (!compiler) compiler.emplace(connection_, c::AttributeSeq(output));
            value = compiler->bind_cast(cast);
        }
        projected.push_back(c::NodeFactory<c::Alias>::make(access,value,block.output_schema[i].name));
    }
    return c::NodeFactory<c::Project>::make(access,std::move(projected),std::move(child));
}

c::LogicalPlan::Ptr Builder::recursive_input(const NativeQueryInput &input) {
    auto access=execution::CurrentAccess::get();
    require(!recursive_scopes_.empty() && recursive_scopes_.back().descriptor==input.loop,
        "Catalyst ingress recursive reference has no active loop owner");
    const auto &owner=recursive_scopes_.back();
    require(owner.output.size()==input.schema.size(),"Catalyst ingress recursive reference width");
    c::LogicalPlan::Attributes output;
    for(size_t column=0;column<input.schema.size();++column) {
        // Working rows can become NULL in a later iteration even when the
        // seed is non-NULL. Type comes from the actual anchor, not PG hints.
        auto field=access.cast<const c::Attribute>(owner.output[column]->new_instance());
        output.push_back(field->with_name(input.schema[column].name)->with_nullability(true));
    }
    consume_entries(1+output.size());
    return c::NodeFactory<c::UnionLoopRef>::make(access,owner.id,std::move(output),false);
}

c::LogicalPlan::Ptr Builder::recursive_set(const NativeQuery &query,const NativeQueryBlock &block) {
    auto access=execution::CurrentAccess::get();
    Builder left(connection_,read_builder_,bindings_,inline_values_);
    left.outer_=outer_;left.outer_.push_back({this,block_id_,{}});left.recursive_scopes_=recursive_scopes_;
    auto anchor=left.build_block(query,block.left);const auto output=anchor->output();
    require(output.size()==block.output_schema.size(),"Catalyst ingress recursive anchor width");
    const auto loop_id=recursive_definition_id_?*recursive_definition_id_:c::CTERelationDef::new_id();
    Builder right(connection_,read_builder_,bindings_,inline_values_);
    right.outer_=outer_;right.outer_.push_back({this,block_id_,{}});right.recursive_scopes_=recursive_scopes_;
    right.recursive_scopes_.push_back({block_id_,loop_id,output});
    auto recursion=right.build_block(query,block.right);
    std::vector<c::AnnotatedType> types;
    for(const auto &field:output)types.emplace_back(field->data_type(),field->type_annotations());
    // DuckDB's recursive Binder fixes the work table/result to the anchor
    // domain; ordinary set common-type inference would change that contract.
    recursion=align_set_branch(block,recursion,types);
    c::ResolveWithCTE::check_if_self_reference_is_placed_correctly(recursion,loop_id);
    if(block.kind==NativeQueryKind::UnionDistinct) {
        anchor=c::NodeFactory<c::Distinct>::make(access,anchor);
        c::LogicalPlan::Attributes history;
        for(const auto &field:output)history.push_back(access.cast<const c::Attribute>(field->new_instance())->with_nullability(true));
        const auto accumulated=c::NodeFactory<c::UnionLoopRef>::make(access,loop_id,std::move(history),true);
        recursion=c::NodeFactory<c::Except>::make(access,recursion,accumulated,false);
    }
    const auto loop=c::NodeFactory<c::UnionLoop>::make(access,loop_id,anchor,recursion);
    c::Project::ProjectList projected;const auto fields=loop->output();
    for(size_t column=0;column<fields.size();++column)
        projected.push_back(c::NodeFactory<c::Alias>::make(access,fields[column],block.output_schema[column].name));
    consume_entries(4+2*fields.size());
    return check_block_output(block,c::NodeFactory<c::Project>::make(access,std::move(projected),loop));
}

c::LogicalPlan::Ptr Builder::build_set(const NativeQuery &query,const NativeQueryBlock &block) {
    if(block.recursive)return recursive_set(query,block);
    auto access=execution::CurrentAccess::get();
    Builder left_builder(connection_,read_builder_,bindings_,inline_values_),right_builder(connection_,read_builder_,bindings_,inline_values_);
    left_builder.outer_=outer_;right_builder.outer_=outer_;
    left_builder.recursive_scopes_=recursive_scopes_;right_builder.recursive_scopes_=recursive_scopes_;
    left_builder.outer_.push_back({this,block_id_,{}});
    right_builder.outer_.push_back({this,block_id_,{}});
    auto left=left_builder.build_block(query,block.left);
    auto right=right_builder.build_block(query,block.right);
    const auto left_output=left->output(),right_output=right->output();
    const auto width=block.output_schema.size();
    require(left_output.size()==width && right_output.size()==width,"Catalyst ingress set branch width");
    std::vector<c::AnnotatedType> native_targets;
    native_targets.reserve(width);
    {
        // All positional set nodes compare/produce the same bound tuple.
        // Derive every column from the actual bound children, as DuckDB's
        // Binder::BindNode(SetOperationNode) does. PG's declared schema is
        // an interface contract, not the native equality/coercion domain.
        // Execution qualification remains downstream.
        const auto &left_schema=query.native_blocks.at(block.left-1).output_schema;
        const auto &right_schema=query.native_blocks.at(block.right-1).output_schema;
        require(left_schema.size()==width && right_schema.size()==width,"Catalyst ingress set declared branch width");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq({}));
        for(size_t i=0;i<width;++i) {
            require((left_output[i]->data_type() != d::LogicalType::HUGEINT ||
                        wide_integer_export(left_output[i], decode_duckdb_type(left_schema[i].type))) &&
                    (right_output[i]->data_type() != d::LogicalType::HUGEINT ||
                        wide_integer_export(right_output[i], decode_duckdb_type(right_schema[i].type))),
                "native set branch has an invalid public return bridge");
            const auto target=compiler.find_set_operation_type({
                c::AnnotatedType(left_output[i]->data_type(),left_output[i]->type_annotations()),
                c::AnnotatedType(right_output[i]->data_type(),right_output[i]->type_annotations())},true);
            require(target.has_value(),"native set operation has no common type");
            native_targets.push_back(*target);
        }
    }
    left=align_set_branch(block,left,native_targets);
    right=align_set_branch(block,right,native_targets);
    c::LogicalPlan::Ptr result;
    // Fixed Spark set-operation mapping. ALL is carried by the real nodes;
    // unsupported execution remains a downstream qualification failure.
    switch (block.kind) {
    case NativeQueryKind::UnionAll: case NativeQueryKind::UnionDistinct:
        result=c::NodeFactory<c::Union>::make(access,left,right);
        if (block.kind==NativeQueryKind::UnionDistinct)
            result=c::NodeFactory<c::Distinct>::make(access,result);
        break;
    case NativeQueryKind::IntersectAll: case NativeQueryKind::IntersectDistinct:
        result=c::NodeFactory<c::Intersect>::make(access,left,right,block.kind==NativeQueryKind::IntersectAll);
        break;
    case NativeQueryKind::ExceptAll: case NativeQueryKind::ExceptDistinct:
        result=c::NodeFactory<c::Except>::make(access,left,right,block.kind==NativeQueryKind::ExceptAll);
        break;
    case NativeQueryKind::Select: throw std::logic_error("SELECT reached set block builder");
    }
    require(bool(result),"Catalyst ingress unknown set block kind");
    const auto output=result->output();
    c::Project::ProjectList projected;
    for (size_t i=0;i<output.size();++i) {
        // The set's output is input occurrence 1 in the bound terminal
        // expressions. Export by declared field ID and position only.
        require(attributes_.emplace(std::make_pair(1u,block.output_schema[i].id),output[i]).second,
            "Catalyst ingress duplicate set output field identity");
        projected.push_back(c::NodeFactory<c::Alias>::make(access,output[i],block.output_schema[i].name));
    }
    auto project=c::NodeFactory<c::Project>::make(access,std::move(projected),result);
    return check_block_output(block,terminal(block,std::move(project)));
}

// DISTINCT ON selects a first ordered representative. WITH TIES includes
// the complete peer group at offset+count. Both use standard logical nodes.
c::LogicalPlan::Ptr Builder::selection_terminal(const NativeQueryBlock &block,
        execution::PlanningBorrow<const c::Project> project) {
    auto access=execution::CurrentAccess::get();
    const auto maximum = uint64_t(INT64_MAX);
    uint64_t upper = 0;
    if (block.has_slice) {
        require(block.offset <= maximum, "Catalyst ingress terminal OFFSET exceeds BIGINT bounds");
        if (block.limit) {
            require(*block.limit <= maximum, "LIMIT + OFFSET exceeds INT64_MAX");
            if (*block.limit <= maximum - block.offset) {
                upper = block.offset + *block.limit;
            } else if (block.with_ties || !block.distinct_on.empty()) {
                upper = maximum; // Existing rank-based selection already uses BIGINT positions.
            } else {
                // Row number and rank cannot exceed the input cardinality.
                // Use a logical bound here, never an estimate or file statistic.
                const auto maximum_rows = project->max_rows();
                const bool pending_grouping_expansion = project->exists([&](const c::LogicalPlan::Ptr &node) {
                    const auto aggregate = access.cast<const c::Aggregate>(node);
                    if (!aggregate) return false;
                    const auto &keys = aggregate->grouping_expressions();
                    return std::any_of(keys.begin(), keys.end(), [&](const auto &key) {
                        return bool(access.cast<const c::BaseGroupingSets>(key));
                    });
                });
                require(maximum_rows && *maximum_rows >= 0 && !pending_grouping_expansion,
                    "LIMIT + OFFSET exceeds INT64_MAX");
                upper = uint64_t(*maximum_rows);
            }
        }
    }
    const auto input=project->child()->output();
    c::Project::ProjectList early(input.begin(),input.end());
    c::Project::ProjectList final(project->project_list().begin(),project->project_list().end());
    c::LogicalPlan::Ptr result=project->child();
    if(block.distinct) result=c::NodeFactory<c::Distinct>::make(access,project);
    std::vector<std::pair<Expression,c::Expression::Ptr>> keys;
    const auto key_slot=[&](const Expression &descriptor)->c::Expression::Ptr {
        for(const auto &key:keys)if(same_group_descriptor(descriptor,key.first))return key.second;
        if(block.distinct) {
            // Match the owned target before rebuilding it: scalar subqueries
            // and volatile expressions carry occurrence identities that need
            // not be semantically equal after a second LP construction.
            for(size_t i=0;i<block.projections.size();++i)if(same_group_descriptor(descriptor,block.projections[i].expression)) {
                auto field=project->project_list()[i]->to_attribute();keys.emplace_back(descriptor,field);return field;
            }
        }
        const auto value=scalar(descriptor,input);
        if(block.distinct) {
            for(const auto &named:project->project_list()) {
                const auto alias=access.cast<const c::Alias>(named);
                if(alias && alias->child()->semantic_equals(*value)) {
                    auto field=alias->to_attribute();keys.emplace_back(descriptor,field);return field;
                }
            }
            throw std::invalid_argument("Catalyst DISTINCT ordering requires selected expressions");
        }
        consume_entries(1);
        const auto alias=c::NodeFactory<c::Alias>::make(access,value,
            "__native_selection_key_"+std::to_string(keys.size()));
        early.push_back(alias);keys.emplace_back(descriptor,alias->to_attribute());
        return alias->to_attribute();
    };
    c::Expression::Children partitions;
    for(const auto &key:block.distinct_on)partitions.push_back(key_slot(key));
    c::SortOrder::Ordering orders;
    for(const auto &key:block.order)orders.push_back(c::NodeFactory<c::SortOrder>::make(access,key_slot(key.expression),
        key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
        key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
    if(!block.distinct) {
        result=c::NodeFactory<c::Project>::make(access,std::move(early),result);
        // Public values unrelated to selection stay above filtering/slicing.
        // Reuse a selected key's materialized identity in the final Project.
        for(size_t i=0;i<final.size();++i) {
            const auto alias=access.cast<const c::Alias>(final[i]);
            if(!alias)continue;
            for(const auto &key:keys) {
                const bool same=i<block.projections.size()?same_group_descriptor(block.projections[i].expression,key.first):
                    alias->child()->semantic_equals(*scalar(key.first,input));
                if(same) {final[i]=access.cast<const c::NamedExpression>(alias->with_new_children({key.second}));break;}
            }
        }
    } else {
        const auto output=project->output();final.assign(output.begin(),output.end());
    }
    CatalystExpressionCompiler key_compiler(connection_,c::AttributeSeq(result->output()));
    for(auto &order:orders)order=key_compiler.bind_order(order);
    if (block.has_slice && block.limit && *block.limit == 0) {
        // Do not let local-relation folding evaluate expressions outside the empty slice.
        c::LogicalPlan::Attributes output;
        output.reserve(final.size());
        for (const auto &column : final) output.push_back(column->to_attribute());
        return c::NodeFactory<c::LocalRelation>::make(access, std::move(output), nullptr, result->is_streaming());
    }
    const auto add_window=[&](bool row_number,const c::Expression::Children &partition)->c::AttributePtr {
        consume_entries(7+orders.size()+partition.size());
        auto window_orders=orders;
        if(window_orders.empty())window_orders.push_back(key_compiler.bind_order(c::NodeFactory<c::SortOrder>::make(access,
            c::NodeFactory<c::Literal>::make(access,d::Value::INTEGER(0)),
            c::SortDirection::ascending(),c::NullOrdering::nulls_first())));
        c::Expression::Ptr function;
        if(row_number)function=bind_native_ranking_window(connection_,c::NodeFactory<c::RowNumber>::make(access));
        else {
            c::Expression::Children children;for(const auto &order:window_orders)children.push_back(order->child());
            function=bind_native_ranking_window(connection_,c::NodeFactory<c::Rank>::make(access,std::move(children)));
        }
        const auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
            c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
        const auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,partition,window_orders,frame);
        const auto alias=c::NodeFactory<c::Alias>::make(access,c::NodeFactory<c::WindowExpression>::make(access,function,spec),
            row_number?"__native_selection_row":"__native_selection_rank");
        result=c::NodeFactory<c::Window>::make(access,c::Window::WindowExpressions{alias},partition,window_orders,result);
        return alias->to_attribute();
    };
    const auto filter=[&](c::Expression::Ptr condition) {
        condition=CatalystExpressionCompiler(connection_,c::AttributeSeq(result->output())).bind_comparison(
            access.cast<const c::BinaryComparison>(condition));
        result=c::NodeFactory<c::Filter>::make(access,condition,result);
    };
    if(!partitions.empty())filter(c::NodeFactory<c::EqualTo>::make(access,add_window(true,partitions),
        c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1))));
    if(block.has_slice && (block.offset || block.limit)) {
        // Spark Limit's literal domain is int4. PG owns int8 counts;
        // standard ranking comparisons retain that domain without a
        // backend-specific LP gate or extending a standard node contract.
        c::AttributePtr row;
        if(block.offset || !block.with_ties)row=add_window(true,{});
        if(block.limit) {
            const auto position=block.with_ties?add_window(false,{}):row;
            filter(c::NodeFactory<c::LessThanOrEqual>::make(access,position,
                c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(int64_t(upper)))));
        }
        if(block.offset)filter(c::NodeFactory<c::GreaterThan>::make(access,row,
            c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(int64_t(block.offset)))));
    }
    if(!orders.empty())result=c::NodeFactory<c::Sort>::make(access,orders,true,result);
    return c::NodeFactory<c::Project>::make(access,std::move(final),result);
}

c::LogicalPlan::Ptr Builder::expression_slice(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access=execution::CurrentAccess::get();
    require(!block.with_ties,"Catalyst ingress expression counts do not support WITH TIES");
    const auto count=[&](const Expression &descriptor,uint64_t frozen)->c::Expression::Ptr {
        if(!descriptor)return c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(int64_t(frozen)));
        auto value=scalar(descriptor,{}); // Counts never bind against the input row.
        require(value->references().empty() && !value->exists([&](const c::Expression::Ptr &part) {
            if(access.cast<const c::OuterReference>(part) || access.cast<const c::AggregateExpression>(part) || access.cast<const c::WindowExpression>(part))return true;
            const auto subquery=access.cast<const c::SubqueryExpression<c::LogicalPlan>>(part);
            return subquery && !subquery->outer_attrs().empty();
        }),"Catalyst ingress slice count cannot capture an input or outer field");
        if(value->data_type()!=d::LogicalType::BIGINT || value->type_annotations())
            value=CatalystExpressionCompiler(connection_,c::AttributeSeq({})).bind_cast(
                c::NodeFactory<c::Cast>::make(access,value,d::LogicalType::BIGINT));
        require(value->data_type()==d::LogicalType::BIGINT && !value->type_annotations(),"Catalyst ingress slice count requires plain BIGINT");
        return value;
    };
    c::LogicalPlan::Ptr result=child;
    if(block.offset_expression || block.offset)result=c::NodeFactory<c::Offset>::make(access,count(block.offset_expression,block.offset),result);
    if(block.limit_expression || block.limit) {
        const auto expression=count(block.limit_expression,block.limit.value_or(0));
        result=c::Limit::apply(expression,result); // One expression identity, two standard nodes.
    }
    consume_entries(3);return result;
}

c::LogicalPlan::Ptr Builder::terminal(const NativeQueryBlock &block,execution::PlanningBorrow<const c::Project> project) {
    auto access = execution::CurrentAccess::get();
    const bool expression_counts=bool(block.limit_expression) || bool(block.offset_expression);
    if (expression_counts) {
        NativeQueryBlock frozen = block;
        bool changed = false;
        if (const auto value = frozen_integer_value(block.limit_expression); value && *value >= 0) {
            frozen.limit = uint64_t(*value);
            frozen.limit_expression.reset();
            changed = true;
        }
        if (const auto value = frozen_integer_value(block.offset_expression); value && *value >= 0) {
            frozen.offset = uint64_t(*value);
            frozen.offset_expression.reset();
            changed = true;
        }
        if (block.limit_expression && frozen_null_count(block.limit_expression)) {
            frozen.limit.reset();
            frozen.limit_expression.reset();
            changed = true;
        }
        if (block.offset_expression && frozen_null_count(block.offset_expression)) {
            frozen.offset = 0;
            frozen.offset_expression.reset();
            changed = true;
        }
        if (changed) return terminal(frozen, project);
    }
    if(!block.distinct_on.empty() || block.with_ties) {
        if(!expression_counts)return selection_terminal(block,project);
        require(!block.with_ties,"Catalyst ingress expression counts do not support WITH TIES");
        NativeQueryBlock selection;selection.distinct=block.distinct;selection.distinct_on=block.distinct_on;
        selection.order=block.order;selection.projections=block.projections;
        return expression_slice(block,selection_terminal(selection,project));
    }
    c::LogicalPlan::Ptr result=project;
    c::Project::ProjectList final_fields;
    if (block.distinct) result=c::NodeFactory<c::Distinct>::make(access,result);
    if(block.order.empty() && !block.has_slice)return result;
    const auto integer_max=uint64_t(std::numeric_limits<int32_t>::max());
    if (block.has_slice) {
        const auto maximum = uint64_t(std::numeric_limits<int64_t>::max());
        require(block.offset <= maximum, "Catalyst ingress terminal OFFSET exceeds BIGINT bounds");
        if (block.limit && *block.limit > maximum - block.offset) {
            require(!expression_counts, "LIMIT + OFFSET exceeds INT64_MAX");
            return selection_terminal(block, project);
        }
        // Spark's physical Limit nodes take int4 counts. Reuse the selection
        // path's BIGINT row positions for counts outside that domain.
        if (!expression_counts &&
            (block.offset > integer_max || (block.limit && *block.limit > integer_max - block.offset)))
            return selection_terminal(block, project);
    }
    const auto slice_literal=[&](uint64_t count) -> c::Expression::Ptr {
        return c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(int32_t(count)));
    };
    if(!block.order.empty()) {
        const auto input=project->child()->output();const auto output=project->output();
        c::SortOrder::Ordering order;
        c::Project::ProjectList hidden_keys;
        bool missing=false;
        for(const auto &key:block.order) {
            require(bool(key.expression),"Catalyst ingress ORDER BY requires an expression");
            const auto &descriptor=key.expression;
            const auto expression=scalar(descriptor,input);
            const bool arithmetic = c::is_bound_bigint_column_offset(*expression);
            c::Expression::Ptr ordering;
            // PG expands a sort target/alias back to its bound expression.
            // Match its actual definition, never its label or ordinal. As in
            // Spark alias resolution, comparison then uses Project output.
            for(size_t i=0;i<project->project_list().size();++i) {
                const auto alias=access.cast<const c::Alias>(project->project_list()[i]);
                if(alias && (alias->child()->semantic_equals(*expression) ||
                        (i<block.projections.size() && same_group_descriptor(descriptor,block.projections[i].expression)))) {
                    ordering=output[i];
                    break;
                }
            }
            if(!ordering) {
                // The already selected expression can be any admitted
                // scalar, including an aggregate slot or a literal. Hidden
                // keys retain their separate native qualification below.
                if (!arithmetic && !access.cast<const c::AttributeReference>(expression)) {
                    require(!block.distinct,"Catalyst ingress DISTINCT ordering must reference its selected bound expressions");
                    for (const auto &hidden:hidden_keys) {
                        const auto alias=access.cast<const c::Alias>(hidden);
                        if (alias->child()->semantic_equals(*expression)) { ordering=hidden->to_attribute();break; }
                    }
                    if (!ordering) {
                        consume_entries(1);
                        auto hidden=c::NodeFactory<c::Alias>::make(access,expression,
                            "__native_sort_"+std::to_string(hidden_keys.size()+1));
                        ordering=hidden->to_attribute();hidden_keys.push_back(hidden);
                    }
                } else if(arithmetic) {
                    const auto value=access.cast<const c::BinaryArithmetic>(expression);
                    c::AttributePtr selected;
                    for(size_t i=0;i<project->project_list().size();++i) {
                        const auto alias=access.cast<const c::Alias>(project->project_list()[i]);
                        const auto reference=alias?access.cast<const c::AttributeReference>(alias->child()):c::AttributePtr{};
                        if(reference && reference->semantic_equals(*value->left())) { selected=output[i];break; }
                    }
                    // Rebase only the attribute. The literal and native definition
                    // already belong to the bound key, including its original probes.
                    ordering = selected ? value->with_new_children({selected, value->right()}) : expression;
                    require(c::is_bound_bigint_column_offset(*ordering),
                        "Catalyst ingress ORDER BY changed its bound column offset");
                    missing|=!selected;
                } else { ordering=expression;missing=true; }
            }
            // The existing computed-sort preparation projects this binary
            // key once for range sampling, local ordering and TopK. Sort
            // the original alias's key while returning its unmodified value.
            if (native_dialect_transforms_key(*connection_.context, ordering->data_type(), ComparisonKeyUse::Ordering))
                ordering = bind_native_collation_key(connection_,
                    c::NodeFactory<c::CollationKey>::make(access, ordering));
            order.push_back(c::NodeFactory<c::SortOrder>::make(access, ordering,
                key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
        }
        require(!block.distinct || !missing,
            "Catalyst ingress DISTINCT ordering must reference its selected bound expressions");
        if (!hidden_keys.empty()) {
            const auto visible=project->project_list();
        c::Project::ProjectList expanded;
        for (const auto &column : visible) expanded.push_back(column);
            expanded.insert(expanded.end(), hidden_keys.begin(), hidden_keys.end());
            result=c::NodeFactory<c::Project>::make(access,std::move(expanded),project->child());
        }
        auto sort=c::NodeFactory<c::Sort>::make(access, std::move(order),true,result);
        result=missing?c::ResolveReferencesInSort::apply_bound(sort):c::LogicalPlan::Ptr(sort);
        const auto final_project=access.cast<const c::Project>(result);
        const auto actual=final_project?access.cast<const c::Sort>(final_project->child()):access.cast<const c::Sort>(result);
        require(bool(actual),"Catalyst ingress missing-attribute resolution lost Sort");
        CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(actual->child()->output()));
        c::SortOrder::Ordering qualified;
        for(const auto &key:actual->order())qualified.push_back(compiler.bind_order(key));
        auto sort_input=actual->child();
        if (query_ && block_id_==query_->native_root && !block.distinct && block.limit && !expression_counts) {
            if (auto keys=access.cast<const c::Project>(sort_input)) {
                const auto text_cast=[&](const c::Expression::Ptr &expression) {
                    return expression->exists([&](const c::Expression::Ptr &part) {
                        const auto cast=access.cast<const c::Cast>(part);
                        return cast && cast->child()->data_type().id()==d::LogicalTypeId::VARCHAR;
                    });
                };
                // A direct, one-to-one projection of a derived query has no
                // intervening evaluation or row selection. Inline those
                // aliases once so the outer limit can protect their payload.
                const auto scope=access.cast<const c::SubqueryAlias>(keys->child());
                const auto source=scope?access.cast<const c::Project>(scope->child()):decltype(keys){};
                if (source) {
                    const auto inner=source->project_list().to_vector();
                    const auto outer=keys->project_list().to_vector();
                    std::unordered_set<c::ExprId,c::ExprIdHash> input_fields;
                    const bool direct=outer.size()==inner.size() && std::all_of(outer.begin(),outer.end(),[&](const auto &field) {
                        const auto alias=access.cast<const c::Alias>(field);
                        const auto attribute=access.cast<const c::AttributeReference>(
                            alias?alias->child():c::Expression::Ptr(field));
                        return attribute && input_fields.insert(attribute->expr_id()).second;
                    });
                    const bool row_local=std::all_of(inner.begin(),inner.end(),[&](const auto &field) {
                        return field->deterministic() && !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*field);
                    });
                    if (direct && row_local && std::any_of(inner.begin(),inner.end(),text_cast)) {
                        auto fields=c::CollapseProject::build_cleaned_project_list(outer,inner);
                        keys=c::NodeFactory<c::Project>::make(access,std::move(fields),source->child(),keys->projection_options());
                    }
                }
                c::AttributeSet order_fields;
                for (const auto &key:qualified) order_fields=order_fields.united(key->references());
                c::AttributeSet required;
                c::Project::ProjectList lower;
                std::unordered_map<c::ExprId,c::NamedExpressionPtr,c::ExprIdHash> deferred;
                for (const auto &field:keys->project_list()) {
                    const auto alias=access.cast<const c::Alias>(field);
                    if (alias && !order_fields.contains(*field) && alias->deterministic() &&
                            !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*alias) && text_cast(alias->child())) {
                        deferred.emplace(field->expr_id(),field);
                        required=required.united(field->references());
                    } else {
                        lower.push_back(field);
                    }
                }
                if (!deferred.empty()) {
                    c::AttributeSet available;
                    for (const auto &field:lower) available=available.added(field->to_attribute());
                    for (const auto &field:keys->child()->output()) {
                        if (required.contains(*field) && !available.contains(*field)) lower.push_back(field);
                    }
                    for (const auto &field:project->project_list()) {
                        const auto delayed=deferred.find(field->expr_id());
                        final_fields.push_back(delayed==deferred.end()?c::NamedExpressionPtr(field->to_attribute()):delayed->second);
                    }
                    sort_input=c::NodeFactory<c::Project>::make(access,std::move(lower),keys->child(),keys->projection_options());
                }
            }
        }
        auto bound=c::NodeFactory<c::Sort>::make(access,std::move(qualified),true,sort_input,actual->hint());
        if (!final_fields.empty()) {
            result=bound;
        } else {
            result=final_project?final_project->with_new_children({bound}):c::LogicalPlan::Ptr(bound);
            if (!hidden_keys.empty())
                result=c::NodeFactory<c::Project>::make(access,c::Project::ProjectList(output.begin(),output.end()),result);
        }
    }
    if(!block.has_slice)return result;
    if(expression_counts)return expression_slice(block,result);
    // Spark AstBuilder.withQueryResultClauses: query Project, global Sort,
    // Offset, then Limit.apply (GlobalLimit(LocalLimit(...))). The original
    // strategy owns upper=limit+offset and its fallback threshold.
    if(block.offset)result=c::NodeFactory<c::Offset>::make(access,slice_literal(block.offset),result);
    if (block.limit) {
        const auto limit=c::Limit::apply(slice_literal(*block.limit),result);
        result=limit;
        if (!final_fields.empty()) {
            limit->child()->set_tag_value(c::PushProjectionThroughLimit::preserve_evaluation_boundary_tag,std::monostate{});
            result=c::NodeFactory<c::Project>::make(access,std::move(final_fields),result,project->projection_options());
        }
    }
    return result;
}

} // namespace lemo::catalyst_ingress_detail
