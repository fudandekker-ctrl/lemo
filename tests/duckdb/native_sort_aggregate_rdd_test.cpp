#include "../native_sort_aggregate_fixture.hpp"
#include "cspark/cli/query_planning.hpp"
#include <iostream>
namespace {
using namespace cspark;
namespace f=test::sort_aggregate;
void exercise(const TableDefinition &fixed,bool complete) {
    f::Fixture fixture(fixed,true,complete);
    for(const auto &rdd:fixture.aggregates) {
        const auto &binding=*rdd->phase_binding();
        auto actual=std::dynamic_pointer_cast<const execution::aggregate::SortAggregateExec>(rdd->region());
        f::check(actual && !binding.required_input_ordering().empty() && !binding.output_ordering().empty(),
            "actual SortAggregate phase lost its input/output ordering certificates");
        f::check(binding.phase()==(complete?catalyst::AggregateMode::Complete:
            (rdd==fixture.aggregates.front()?catalyst::AggregateMode::Final:catalyst::AggregateMode::Partial)),
            "original replacement changed aggregate phase identity");
        const auto schema=native_rdd_task_output_schema(*rdd);
        const auto core=compile_native_aggregate_core(*rdd,schema);
        const auto order=compile_native_aggregate_output_sort(*rdd,schema);
        f::check(core.computation && order.computation && core.output_layout && order.output_layout,
            "actual SortAggregate did not produce both independent native computations");
        const auto &sort=order.computation->fragment();
        f::check((sort.format_version==39 || sort.format_version==40) && sort.output_schema==schema &&
            sort.partitioning.scope==NativePartitionScope::RowLocal,
            "output ordering did not use existing local Sort format and exact sealed layout");
        f::check(core.computation->fragment().output_schema==schema &&
            core.output_layout->business_to_storage()==order.output_layout->business_to_storage(),
            "core/local Sort changed business ordinals or native state storage slots");
        if(binding.phase()==catalyst::AggregateMode::Partial) {
            f::check(core.computation->fragment().partitioning.scope==NativePartitionScope::PartialAggregate &&
                sort.format_version==40 && sort.state_codec,
                "Partial lost local aggregate/state-preserving Sort capabilities");
            for(auto ordinal:binding.buffer_output_ordinals())
                f::check(core.computation->fragment().output_schema.at(ordinal)==sort.output_schema.at(ordinal),
                    "local ordering changed a native aggregate state payload slot");
        }
        auto request=f::request(*actual);
        request.aggregate_expressions[0]=std::make_shared<catalyst::AggregateExpression>(
            request.aggregate_expressions[0]->aggregate_function(),catalyst::AggregateMode::PartialMerge,false);
        f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        request=f::request(*actual);request.is_streaming=true;
        f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        request=f::request(*actual);request.initial_input_buffer_offset+=1;
        if(binding.phase()==catalyst::AggregateMode::Final) {
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
            request=f::request(*actual);
            auto metadata=fixture.services->open_compile_session();
            request.aggregate_expressions[0]=std::make_shared<catalyst::AggregateExpression>(
                bind_native_count_star(metadata->connection()),catalyst::AggregateMode::Final,false);
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),rdd->parent());});
        }
        auto input=rdd->parent()->region()->output();input.front()=input.front()->with_nullability(!input.front()->nullable());
        f::rejects([&]{binding.validate(*actual,input,native_rdd_task_output_schema(*rdd->parent()));});
        if(auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(rdd->parent())) {
            request=f::request(*actual);request.child=sorted->parent()->region();
            f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),sorted->parent());});
        }
    }
    f::Fixture disabled(fixed,false,complete);
    for(const auto &rdd:disabled.aggregates)
        f::check(!rdd->phase_binding()->is_sort_aggregate(),"disabled optional rule changed HashAggregate identity");
}
void grouped_single_final(const TableDefinition &fixed) {
    f::Fixture fixture(fixed,true,false,false,true);
    const auto final=fixture.aggregates.front();
    f::check(final->phase_binding()->phase()==catalyst::AggregateMode::Final &&
        final->phase_binding()->is_sort_aggregate() && !final->phase_binding()->group_input_ordinals().empty(),
        "grouped Single fixture lost its actual separate Sort Final phase");
    auto reader=final->parent();
    while(const auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(reader))reader=narrow->parent();
    const auto gather=std::dynamic_pointer_cast<NativeShuffledRDD>(reader);
    f::check(gather && gather->get_num_partitions()==1 && !gather->hash_binding() &&
        std::dynamic_pointer_cast<NativeAggregateRDD>(gather->parent()),
        "grouped Final must consume the actual Partial through Single Gather and local Sort");
    const auto lowered=lower_native_rdd_execution(fixture.wrapper,{physical::PlanId(213),0},physical::SessionId(214));
    f::check(lowered.query.stages.size()==2 && validate_plan(lowered.query).size()==2,
        "grouped Single Final core/local Sort added a materialization or lost complete input proof");
    const PlanStage *maps=nullptr,*reduce=nullptr;
    for(const auto &stage:lowered.query.stages) {
        if(stage.id==lowered.query.result_stage)reduce=&stage;else maps=&stage;
    }
    f::check(maps && reduce && maps->tasks.size()==2 && reduce->tasks.size()==1 && maps->exchanges.size()==1 &&
        maps->exchanges[0].kind==ExchangeKind::Gather && reduce->tasks[0].input_ports.size()==1 &&
        reduce->tasks[0].input_ports[0].kind==PartitionReadKind::Gather,
        "grouped Single Final lost the original complete Gather map domain");
    // This qualification belongs to Sort Final. Preserve the old Hash grouped
    // Final refusal instead of silently extending its selected Hash contract.
    f::rejects([&]{f::Fixture disabled(fixed,false,false,false,true);});
}
void one_partition_is_not_single(const TableDefinition &fixed) {
    f::Fixture fixture(fixed,true,false);
    auto final=fixture.aggregates.front(),partial=fixture.aggregates.back();
    auto parent=partial->parent();
    f::check(parent->get_num_partitions()==1 &&
        !std::dynamic_pointer_cast<const catalyst::SinglePartition>(parent->region()->output_partitioning()),
        "negative fixture must have one actual partition without a prepared Single guarantee");
    const auto actual=std::dynamic_pointer_cast<const execution::aggregate::SortAggregateExec>(final->region());
    auto request=f::request(*actual);request.child=parent->region();request.initial_input_buffer_offset=0;
    for(auto &call:request.aggregate_expressions)
        call=std::make_shared<catalyst::AggregateExpression>(call->aggregate_function(),catalyst::AggregateMode::Complete,
            call->is_distinct(),call->filter(),call->result_id());
    f::rejects([&]{fixture.backend->sort_aggregate(f::sort_node(request),parent);});
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto root=util::ThreadContext::bind_root();f::Directory directory;
        DuckDBExecutor writer((directory.path/"writer").string());const auto file=directory.path/"input.parquet";
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(NULL,NULL),(1,20),(1,20),(2,NULL))t(key,value)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        const auto fixed=discover_parquet_table({file,file});
        exercise(fixed,false);exercise(fixed,true);grouped_single_final(fixed);
        one_partition_is_not_single(discover_parquet_table({file}));directory.success=true;
        std::cout<<"Native SortAggregate typed phases/core/local Sort contracts passed; no Worker execution claimed\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
