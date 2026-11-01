#include <google/protobuf/unknown_field_set.h>
#include "../task_plan_fixture.hpp"
#include "../selected_partition_fixture.hpp"
#include "../historical_publication_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "../rpc_fixture.hpp"
#include "cspark/worker/task_execution.hpp"
#include "../../src/protocol/worker_wire.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/plan/plan.hpp"
#include "cspark/protocol/remote_task.hpp"
#include "cspark/executor/executor.hpp"

#include <filesystem>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <iomanip>
#include <sstream>
#include <unistd.h>

namespace fs = std::filesystem;
using cspark::TaskOperation;
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}

void rejects(const std::function<void()> &action, const std::string &label) {
    bool failed = false;
    try { action(); } catch (const std::exception &) { failed = true; }
    require(failed, "accepted " + label);
}

std::string read(const fs::path &path) {
    std::ifstream file(path);
    std::ostringstream content;
    content << file.rdbuf();
    return content.str();
}

void save(const fs::path &path, const std::string &text) {
    std::ofstream file(path);
    file << text;
    file.close();
    require(bool(file), "cannot write test fixture");
}

int64_t scalar(cspark::DuckDBExecutor &executor, const std::string &sql) {
    int64_t value = -1;
    executor.query(sql, [&](duckdb_data_chunk chunk) {
        value = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return value;
}

void remote_envelope_tests(const cspark::TaskSpec &spec) {
    cspark::RemoteTask task;task.spec=spec;
    task.files={{{"127.0.0.1",1234},"source",spec.inputs[0].bytes,{},{},cspark::InputOrigin::Unknown}};
    // Construct wire independently, so decoder rejection cannot be hidden by
    // the public encoder rejecting the fixture before decoding is reached.
    const auto wire=[&](const cspark::RemoteTask &value,unsigned version) {
        std::ostringstream out;
        out << "CSPARK_REMOTE " << version << '\n' << std::quoted(cspark::encode_task_spec(value.spec)) << '\n' << value.files.size() << '\n';
        for(const auto &file:value.files) {
            if(version!=1)out << "file ";
            if(version>=4)out << (file.origin==cspark::InputOrigin::ExchangeOutput?"exchange ":file.origin==cspark::InputOrigin::CoordinatorSource?"source ":"unknown ");
            out << std::quoted(file.owner.str()) << ' ' << std::quoted(file.key) << ' ' << file.bytes << ' '
                << std::quoted(file.fallback.port?file.fallback.str():"") << ' ' << std::quoted(file.fallback_key) << '\n';
        }
        if(version>=4)out << "has_publication " << bool(value.publication) << '\n';
        if(value.publication)out << "publication " << std::quoted(value.publication->catalog.str()) << ' '
            << std::quoted(value.publication->request_id) << ' ' << std::quoted(value.publication->uri) << '\n';
        if(version>=5)out << "registration " << std::quoted(value.registration) << '\n';
        if(version==6)out << "native_write " << std::quoted(std::string("retired")) << '\n';
        if(version==7){out << "broadcast_inputs " << value.broadcast_inputs.size() << '\n';
            for(const auto &entry:value.broadcast_inputs)out << entry.first << ' ' << std::quoted(entry.second) << '\n';}
        return out.str();
    };
    for(unsigned version:{1u,2u,4u,5u}) {
        auto valid=task;
        if(version>=4)valid.files[0].origin=cspark::InputOrigin::CoordinatorSource;
        if(version==5)valid.registration="lease";
        const auto expected=cspark::encode_remote_task(valid);
        require(cspark::encode_remote_task(cspark::decode_remote_task(wire(valid,version)))==expected,"remote envelope version normalization");
        if(version!=2)require(wire(valid,version)==expected,"remote encoder wire changed");
        for(int which=0;which<4;++which){
            auto bad=valid;
            if(which==0)bad.files[0].key="../source";
            if(which==1)++bad.files[0].bytes;
            if(which==2)bad.files[0].fallback_key="fallback";
            if(which==3)bad.files.clear();
            rejects([&]{cspark::encode_remote_task(bad);},"invalid remote envelope at encode");
            rejects([&]{cspark::decode_remote_task(wire(bad,version));},"invalid remote envelope at decode");
        }
        rejects([&]{cspark::decode_remote_task(wire(valid,version)+"trailing");},"trailing remote data");
    }
    auto bad=task;bad.registration="../lease";
    rejects([&]{cspark::decode_remote_task(wire(bad,5));},"invalid decoded registration");
    bad=task;
    rejects([&]{cspark::decode_remote_task(wire(bad,6));},"retired Remote6 accepted");
    bad=task;bad.publication=cspark::RemoteTableWrite{{"127.0.0.1",1235},"request","s3://bucket/output"};
    rejects([&]{cspark::decode_remote_task(wire(bad,3));},"decoded publication on compute task");
    bad=task;bad.broadcast_inputs={{0,std::string(64,'a')}};
    rejects([&]{cspark::decode_remote_task(wire(bad,7));},"decoded broadcast on legacy task");
    auto broken=cspark::encode_remote_task(task);
    const auto &output=spec.output_ports.at(0);
    const auto prefix="port "+std::to_string(output.port)+" "+std::to_string(unsigned(output.layout))+" ";
    const auto original=prefix+std::to_string(output.buckets)+" "+std::to_string(output.partition)+" "+std::to_string(output.key_field);
    const auto token=broken.find(original);require(token!=std::string::npos,"missing inner spec fixture");
    broken.replace(token,original.size(),prefix+"0 "+std::to_string(output.partition)+" "+std::to_string(output.key_field));
    rejects([&]{cspark::decode_remote_task(broken);},"invalid nested TaskSpec");
}

void protocol_tests(const fs::path &root) {
    {
        cspark::TaskSpec native;
        native.identity={"native-codec",1,2,3};native.operation=TaskOperation::LocalPlan;
        native.output_directory=root/"native-output";native.inputs={{root/"native-input.parquet",10}};
        native.input_ports={{1,{0}}};native.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
        const cspark::Schema columns{{1,"k",{},true}};
        native.native_fragment=cspark::NativeTaskFragment{1,"v2.0.0",cspark::native_fragment_build_id,
            std::string("\0\xff\"\\\n",5),{{1,"fixed-source-11",columns}},columns};
        const auto wire=cspark::encode_task_spec(native);
        require(wire.rfind("CSPARK_TASK 6\n",0)==0 && wire.find('\0')==std::string::npos,"native binary payload was not framed");
        const auto decoded=cspark::decode_task_spec(wire);
        require(decoded.native_fragment && !decoded.local_plan &&
            decoded.native_fragment->payload==native.native_fragment->payload &&
            cspark::encode_task_spec(decoded)==wire,"native task roundtrip");
        cspark::RemoteTask remote;remote.spec=native;remote.files={{{"127.0.0.1",1234},"native",10,{}, {},cspark::InputOrigin::CoordinatorSource}};
        const auto encoded=cspark::encode_remote_task(remote);
        require(cspark::encode_remote_task(cspark::decode_remote_task(encoded))==encoded,"native remote roundtrip");
        auto object=native;object.inputs={{{},0,"file:///fixed/native.parquet"}};
        const auto object_wire=cspark::encode_task_spec(object);
        require(object_wire.rfind("CSPARK_TASK 17\n",0)==0 && cspark::required_task_protocol(object)==17 &&
            cspark::encode_task_spec(cspark::decode_task_spec(object_wire))==object_wire,"native object Task17 roundtrip");
        cspark::RemoteTask object_remote;object_remote.spec=object;object_remote.files.resize(1);
        require(cspark::encode_remote_task(cspark::decode_remote_task(cspark::encode_remote_task(object_remote)))==cspark::encode_remote_task(object_remote),
            "native object Remote roundtrip");
        auto downgraded_object=object_wire;downgraded_object.replace(0,std::string("CSPARK_TASK 17").size(),"CSPARK_TASK 6");
        rejects([&]{cspark::decode_task_spec(downgraded_object);},"object native Task downgrade accepted");
        auto fake_object=wire;fake_object.replace(0,std::string("CSPARK_TASK 6").size(),"CSPARK_TASK 17");
        rejects([&]{cspark::decode_task_spec(fake_object);},"object protocol without object accepted");
        auto object_range=object;object_range.inputs[0].range=cspark::ParquetReadRange{0,1};
        const auto object_range_wire=cspark::encode_task_spec(object_range);
        require(object_range_wire.rfind("CSPARK_TASK 25\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(object_range_wire))==object_range_wire,
            "native object range Task25 roundtrip");
        for(const auto version:{17u,24u}) {
            auto old=object_range_wire;old.replace(0,std::string("CSPARK_TASK 25").size(),"CSPARK_TASK "+std::to_string(version));
            rejects([&]{cspark::decode_task_spec(old);},"native object range old Task downgrade accepted");
        }
        for(unsigned which=0;which<4;++which) {
            auto bad=object;
            if(which==0)bad.inputs[0].path=root/"both";
            if(which==1)bad.inputs[0].range=cspark::ParquetReadRange{1,1};
            if(which==2)bad.inputs[0].uri="s3://bucket/prefix/*";
            if(which==3)bad.inputs[0].empty=true;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native object input");
        }
        auto partitioned=native; partitioned.native_fragment->format_version=2;
        partitioned.native_fragment->partitioning.scope=cspark::NativePartitionScope::RowLocal;
        partitioned.output_ports={{0,cspark::OutputLayout::Hash,5,0,1}};
        // UNION ALL preserves each branch's partition domain through explicit
        // native Narrow groups; the same proxy port is not a dataset identity.
        cspark::ExecutionPlan union_plan;union_plan.partition_count=2;
        union_plan.partition_rule=cspark::PartitionRule::DuckDBHash;union_plan.result_stage=3;
        auto rows=*partitioned.native_fragment;
        for(uint32_t side=1;side<=2;++side) {
            cspark::PlanStage stage;stage.id=side;stage.native_fragment=rows;
            for(uint32_t index=0;index<2;++index) {
                cspark::PlanTask task;task.id=index;
                cspark::PlanInput input;input.file=root/("branch-"+std::to_string(side)+"-"+std::to_string(index)+".parquet");
                task.inputs.push_back(input);task.input_ports={{1,{0},cspark::PartitionReadKind::Source,0}};
                task.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};stage.tasks.push_back(std::move(task));
            }
            union_plan.stages.push_back(std::move(stage));
        }
        cspark::PlanStage stitched;stitched.id=3;stitched.native_fragment=rows;
        for(uint32_t side=1;side<=2;++side)for(uint32_t index=0;index<2;++index) {
            cspark::PlanTask task;task.id=static_cast<uint32_t>(stitched.tasks.size());
            cspark::PlanInput input;input.producer=cspark::ProducerPartition{side,index,0,0};
            task.inputs.push_back(input);task.input_ports={{1,{0},cspark::PartitionReadKind::Narrow,0,side}};
            task.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};stitched.tasks.push_back(std::move(task));
        }
        union_plan.stages.push_back(std::move(stitched));cspark::validate_plan(union_plan);
        require(cspark::encode_plan(cspark::decode_plan(cspark::encode_plan(union_plan,"native-union"),"native-union"),"native-union")==
            cspark::encode_plan(union_plan,"native-union"),"native Narrow groups roundtrip");
        auto missing_union=union_plan;missing_union.stages.back().tasks.pop_back();
        rejects([&]{cspark::validate_plan(missing_union);},"incomplete native Narrow branch");
        auto duplicate_union=union_plan;duplicate_union.stages.back().tasks[1].inputs[0]=duplicate_union.stages.back().tasks[0].inputs[0];
        rejects([&]{cspark::validate_plan(duplicate_union);},"repeated native Narrow block");
        auto mixed_union=union_plan;for(auto &task:mixed_union.stages.back().tasks)task.input_ports[0].read_group.reset();
        rejects([&]{cspark::validate_plan(mixed_union);},"native Narrow input mixes datasets without provenance");
        auto invalid_group=union_plan;invalid_group.stages.back().tasks[0].input_ports[0].kind=cspark::PartitionReadKind::Source;
        rejects([&]{cspark::validate_plan(invalid_group);},"native source uses Narrow group");
        const auto version7=cspark::encode_task_spec(partitioned);
        require(version7.rfind("CSPARK_TASK 7\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(version7))==version7,"native Hash Task v7 roundtrip");
        auto downgrade=version7;downgrade.replace(0,std::string("CSPARK_TASK 7\n").size(),"CSPARK_TASK 6\n");
        rejects([&]{cspark::decode_task_spec(downgrade);},"native v2 payload accepted in Task v6");
        auto aggregate=partitioned;aggregate.native_fragment->partitioning={cspark::NativePartitionScope::HashAggregate,{{1,1}}};
        aggregate.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
        const auto version8=cspark::encode_task_spec(aggregate);
        require(version8.rfind("CSPARK_TASK 8\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version8))==version8,"native grouped Task v8 roundtrip");
        auto downgraded8=version8;downgraded8.replace(0,std::string("CSPARK_TASK 8").size(),"CSPARK_TASK 7");
        rejects([&]{cspark::decode_task_spec(downgraded8);},"native aggregate accepted Task v7 downgrade");
        auto missing_key=aggregate;missing_key.native_fragment->partitioning.keys.clear();
        rejects([&]{cspark::encode_task_spec(missing_key);},"native aggregate missing key accepted");
        auto states=aggregate;states.native_fragment->format_version=3;
        const auto version9=cspark::encode_task_spec(states);
        require(version9.rfind("CSPARK_TASK 9\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version9))==version9,"native state Task v9 roundtrip");
        auto downgraded9=version9;downgraded9.replace(0,std::string("CSPARK_TASK 9").size(),"CSPARK_TASK 8");
        rejects([&]{cspark::decode_task_spec(downgraded9);},"native states accepted Task v8 downgrade");
        states.native_fragment->partitioning={cspark::NativePartitionScope::PartialAggregate,{}};
        require(cspark::native_task_protocol(*states.native_fragment)==9 &&
            cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(states)))==cspark::encode_task_spec(states),"partial state Task v9 roundtrip");
        auto reused=aggregate;reused.native_fragment->format_version=4;
        auto second_source=reused.native_fragment->sources[0];second_source.port=2;second_source.identity="second-source";
        reused.native_fragment->sources.push_back(second_source);
        reused.inputs.push_back({root/"native-input-2.parquet",10});reused.input_ports={{1,{0}},{2,{1}}};
        reused.native_fragment->partitioning={cspark::NativePartitionScope::HashJoinAggregate,{{1,1},{2,1}}};
        const auto version10=cspark::encode_task_spec(reused);
        require(version10.rfind("CSPARK_TASK 10\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(version10))==version10,"reused Join aggregate Task v10 roundtrip");
        auto downgraded10=version10;downgraded10.replace(0,std::string("CSPARK_TASK 10").size(),"CSPARK_TASK 9");
        rejects([&]{cspark::decode_task_spec(downgraded10);},"reused Join aggregate accepted Task v9 downgrade");
        auto broadcast=reused;broadcast.native_fragment->format_version=17;broadcast.native_fragment->join_keys=true;
        broadcast.native_fragment->partitioning={cspark::NativePartitionScope::BroadcastJoin,{{1,1},{2,1}},cspark::NativeBroadcastJoin{2,1}};
        const auto broadcast_wire=cspark::encode_task_spec(broadcast);
        require(broadcast_wire.rfind("CSPARK_TASK 26\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(broadcast_wire))==broadcast_wire,
            "native Broadcast Task26 roundtrip");
        auto old_broadcast=broadcast_wire;old_broadcast.replace(0,std::string("CSPARK_TASK 26").size(),"CSPARK_TASK 25");
        rejects([&]{cspark::decode_task_spec(old_broadcast);},"native Broadcast old Task25 downgrade");
        for(unsigned which=0;which<5;++which) {
            auto bad=broadcast;
            if(which==0)bad.native_fragment->partitioning.broadcast.reset();
            if(which==1)bad.native_fragment->partitioning.broadcast->probe_port=2;
            if(which==2)bad.native_fragment->partitioning.broadcast->build_port=3;
            if(which==3)bad.native_fragment->join_keys=false;
            if(which==4)bad.native_fragment->partitioning.scope=cspark::NativePartitionScope::HashJoin;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native Broadcast identity/scope");
        }
        auto map = broadcast;
        auto &map_fragment = *map.native_fragment;
        map_fragment.format_version = 22;
        map_fragment.partitioning = {};
        map_fragment.partitioning.scope = cspark::NativePartitionScope::MapPipeline;
        map_fragment.partitioning.probe_port = 1;
        map_fragment.partitioning.build_ports = {2};
        const auto map_wire = cspark::encode_task_spec(map);
        require(map_wire.rfind("CSPARK_TASK 31\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(map_wire))==map_wire,"Map pipeline Task31 roundtrip");
        require(!cspark::task_protocol_compatible(map,30) && cspark::task_protocol_compatible(map,31),
            "Map pipeline dispatched to old Worker30");
        for (unsigned which = 0; which < 4; ++which) {
            auto bad = map;
            if (which == 0) bad.native_fragment->partitioning.build_ports.push_back(2);
            if (which == 1) bad.native_fragment->partitioning.probe_port = 2;
            if (which == 2) bad.native_fragment->partitioning.build_ports = {3};
            if (which == 3) bad.native_fragment->format_version = 17;
            rejects([&]{cspark::encode_task_spec(bad);},"Map pipeline accepted malformed input domains");
        }
        auto concatenated=map;auto &union_fragment=*concatenated.native_fragment;
        union_fragment.format_version=23;union_fragment.partitioning={cspark::NativePartitionScope::UnionLocal,{}};
        union_fragment.join_keys=false;union_fragment.composition=true;
        const auto union_wire=cspark::encode_task_spec(concatenated);
        require(union_wire.rfind("CSPARK_TASK 32\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(union_wire))==union_wire,
            "Union local Task32 roundtrip");
        require(!cspark::task_protocol_compatible(concatenated,31) && cspark::task_protocol_compatible(concatenated,32),"Union local dispatched to old Worker31");
        for(const auto version:{23,25,31}) {
            auto downgraded=union_wire;downgraded.replace(0,std::string("CSPARK_TASK 32").size(),"CSPARK_TASK "+std::to_string(version));
            rejects([&]{cspark::decode_task_spec(downgraded);},"Union local admitted old Task envelope");
        }
        for(unsigned which=0;which<3;++which) {
            auto bad=concatenated;
            if(which==0)bad.native_fragment->format_version=6;
            if(which==1)bad.native_fragment->composition=false;
            if(which==2)bad.native_fragment->window=true;
            rejects([&]{cspark::encode_task_spec(bad);},"Union local admitted incompatible metadata");
        }
        auto grouped=concatenated;grouped.native_fragment->format_version=24;grouped.native_fragment->partitioning.scope=cspark::NativePartitionScope::GroupedUnionLocal;
        const auto grouped_wire=cspark::encode_task_spec(grouped);
        require(grouped_wire.rfind("CSPARK_TASK 33\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(grouped_wire))==grouped_wire,"grouped Union Task33 roundtrip");
        require(!cspark::task_protocol_compatible(grouped,32) && cspark::task_protocol_compatible(grouped,33),"grouped Union admitted old Worker32");
        for(const auto version:{23,25,32}) {
            auto old=grouped_wire;old.replace(0,std::string("CSPARK_TASK 33").size(),"CSPARK_TASK "+std::to_string(version));
            rejects([&]{cspark::decode_task_spec(old);},"grouped Union admitted old Task envelope");
        }
        auto retained=reused;retained.native_fragment->format_version=21;
        retained.native_fragment->partitioning={cspark::NativePartitionScope::HashJoin,{{1,1},{2,1}}};
        retained.native_fragment->output_lineage={{1,{1,1}}};
        const auto retained_wire=cspark::encode_task_spec(retained);
        require(retained_wire.rfind("CSPARK_TASK 30\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(retained_wire))==retained_wire,"Hash lineage Task30 roundtrip");
        require(!cspark::task_protocol_compatible(retained,29) && cspark::task_protocol_compatible(retained,30),
            "Hash lineage dispatched to old Worker29");
        auto downgraded_retained=retained_wire;downgraded_retained.replace(0,std::string("CSPARK_TASK 30").size(),"CSPARK_TASK 29");
        rejects([&]{cspark::decode_task_spec(downgraded_retained);},"Hash lineage Task downgrade accepted");
        auto missing_retained=retained;missing_retained.native_fragment->output_lineage.clear();
        rejects([&]{cspark::encode_task_spec(missing_retained);},"Hash lineage missing proof accepted");
        auto nested=broadcast;nested.native_fragment->format_version=20;nested.native_fragment->join_keys=false;
        nested.native_fragment->partitioning={cspark::NativePartitionScope::PartitionedNestedLoopJoin,{},cspark::NativeBroadcastJoin{2,1}};
        const auto nested_wire=cspark::encode_task_spec(nested);
        require(nested_wire.rfind("CSPARK_TASK 29\n",0)==0 &&
            cspark::encode_task_spec(cspark::decode_task_spec(nested_wire))==nested_wire,"partitioned non-equi Task29 roundtrip");
        require(!cspark::task_protocol_compatible(nested,28) && cspark::task_protocol_compatible(nested,29),"non-equi Task accepted old Worker28");
        auto downgraded_nested=nested_wire;downgraded_nested.replace(0,std::string("CSPARK_TASK 29").size(),"CSPARK_TASK 28");
        rejects([&]{cspark::decode_task_spec(downgraded_nested);},"non-equi Task accepted protocol downgrade");
        for(unsigned which=0;which<6;++which) {
            auto bad=nested;
            if(which==0)bad.native_fragment->partitioning.broadcast.reset();
            if(which==1)bad.native_fragment->partitioning.broadcast->probe_port=2;
            if(which==2)bad.native_fragment->partitioning.keys={{1,1}};
            if(which==3)bad.native_fragment->join_keys=true;
            if(which==4)bad.native_fragment->format_version=17;
            if(which==5)bad.native_fragment->any_join=true;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid non-equi roles/keys/format");
        }
        auto range=native;range.native_fragment->format_version=19;range.native_fragment->partitioning={cspark::NativePartitionScope::Single,{}};
        range.native_fragment->output_schema={{1,"lo",{},true},{2,"hi",{},true}};
        range.native_fragment->range=cspark::NativeRangeContract{cspark::NativeRangeRole::Bounds,3,1,0,0,{{0,false,false}}};
        const auto range_wire=cspark::encode_task_spec(range);
        require(range_wire.rfind("CSPARK_TASK 28\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(range_wire))==range_wire,"native Range Task28 roundtrip");
        auto old_range_protocol=range_wire;old_range_protocol.replace(0,std::string("CSPARK_TASK 28").size(),"CSPARK_TASK 27");rejects([&]{cspark::decode_task_spec(old_range_protocol);},"old Task27 accepted Range graph");
        auto bad_range=range;bad_range.native_fragment->range->bounds_port=1;rejects([&]{cspark::encode_task_spec(bad_range);},"Bounds accepted second source role");
        bad_range=range;bad_range.native_fragment->range->keys[0].column_index=99;rejects([&]{cspark::encode_task_spec(bad_range);},"Range accepted invalid key");
        bad_range=range;bad_range.native_fragment->range.reset();rejects([&]{cspark::encode_task_spec(bad_range);},"Range graph accepted absent contract");
        auto skew=broadcast;skew.native_fragment->format_version=18;skew.native_fragment->partitioning.scope=cspark::NativePartitionScope::SkewJoin;skew.native_fragment->partitioning.broadcast.reset();
        const auto skew_wire=cspark::encode_task_spec(skew);require(skew_wire.rfind("CSPARK_TASK 27\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(skew_wire))==skew_wire,"native Skew Task27 roundtrip");
        require(!cspark::task_protocol_compatible(skew,26) && cspark::task_protocol_compatible(skew,27),"native Skew accepted old Worker26");
        auto downgraded_skew=skew_wire;downgraded_skew.replace(0,std::string("CSPARK_TASK 27").size(),"CSPARK_TASK 26");rejects([&]{cspark::decode_task_spec(downgraded_skew);},"native Skew accepted Task26 downgrade");
        for(unsigned which=0;which<5;++which){auto bad=skew;if(which==0)bad.native_fragment->format_version=17;if(which==1)bad.native_fragment->join_keys=false;if(which==2)bad.native_fragment->partitioning.scope=cspark::NativePartitionScope::HashJoin;if(which==3)bad.native_fragment->partitioning.broadcast=cspark::NativeBroadcastJoin{2,1};if(which==4)bad.native_fragment->window=true;rejects([&]{cspark::encode_task_spec(bad);},"invalid native Skew graph capability");}
        auto future=skew_wire;future.replace(0,std::string("CSPARK_TASK 27").size(),"CSPARK_TASK 28");rejects([&]{cspark::decode_task_spec(future);},"future Task28 was accepted");
        auto wide=broadcast;wide.native_fragment->partitioning.scope=cspark::NativePartitionScope::HashJoin;wide.native_fragment->partitioning.broadcast.reset();
        for(auto &source:wide.native_fragment->sources)source.schema[0].type={cspark::TypeKind::Varchar};
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(wide)))==cspark::encode_task_spec(wide),"native wide-key Hash Task26 roundtrip");
        wide.table_output=cspark::TableOutput{0,wide.native_fragment->output_schema};wide.inputs[0].range=cspark::ParquetReadRange{1,3};
        require(cspark::required_task_protocol(wide)==26,"native Join range/table max capability lost");
        auto candidates=aggregate;candidates.native_fragment->format_version=5;
        candidates.native_fragment->state_codec=true;
        candidates.native_fragment->topn=cspark::NativeTopNContract{cspark::NativeTopNRole::Local,7,0,{{0,true,false}}};
        const auto version11=cspark::encode_task_spec(candidates);
        require(version11.rfind("CSPARK_TASK 11\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version11))==version11 &&
            cspark::decode_task_spec(version11).native_fragment->state_codec,"native local Top-N Task v11 roundtrip");
        auto composition=aggregate;composition.native_fragment->format_version=6;
        composition.native_fragment->composition=true;composition.native_fragment->partitioning={};
        composition.native_fragment->state_codec=true;
        const auto version12=cspark::encode_task_spec(composition);
        require(version12.rfind("CSPARK_TASK 12\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version12))==version12,
            "native composition Task v12 roundtrip");
        auto distinct=composition;distinct.native_fragment->format_version=7;
        distinct.native_fragment->state_codec=false;
        distinct.native_fragment->partitioning={cspark::NativePartitionScope::HashDistinct,{{1,1}}};
        const auto version13=cspark::encode_task_spec(distinct);
        require(version13.rfind("CSPARK_TASK 13\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version13))==version13,
            "native HashDistinct Task v13 roundtrip");
        auto window=distinct;window.native_fragment->format_version=8;
        window.native_fragment->window=true;window.native_fragment->composition=false;
        window.native_fragment->partitioning={cspark::NativePartitionScope::HashWindow,{{1,1}}};
        const auto version14=cspark::encode_task_spec(window);
        require(version14.rfind("CSPARK_TASK 14\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version14))==version14,
            "native HashWindow Task v14 roundtrip");
        auto downgraded14=version14;downgraded14.replace(0,std::string("CSPARK_TASK 14").size(),"CSPARK_TASK 13");
        rejects([&]{cspark::decode_task_spec(downgraded14);},"HashWindow accepted Task v13 downgrade");
        auto frames=window;frames.native_fragment->format_version=9;frames.native_fragment->window_frames=true;
        const auto version15=cspark::encode_task_spec(frames);
        require(version15.rfind("CSPARK_TASK 15\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version15))==version15,
            "native window frames Task v15 roundtrip");
        auto downgraded15=version15;downgraded15.replace(0,std::string("CSPARK_TASK 15").size(),"CSPARK_TASK 14");
        rejects([&]{cspark::decode_task_spec(downgraded15);},"window frames accepted Task v14 downgrade");
        for(unsigned which=0;which<4;++which) {
            auto bad=frames;
            if(which==0)bad.native_fragment->window_frames=false;
            if(which==1)bad.native_fragment->window=false;
            if(which==2)bad.native_fragment->format_version=8;
            if(which==3)bad.native_fragment->partitioning.scope=cspark::NativePartitionScope::HashDistinct;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid extended window capability");
        }
        frames.native_fragment->partitioning={};frames.native_fragment->composition=true;frames.native_fragment->state_codec=true;
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(frames)))==cspark::encode_task_spec(frames),
            "complete extended window composition/state codec roundtrip");
        auto any=frames;any.native_fragment->format_version=10;any.native_fragment->any_join=true;
        const auto version16=cspark::encode_task_spec(any);
        require(version16.rfind("CSPARK_TASK 16\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version16))==version16,
            "native complete ANY Join Task v16 roundtrip with window/CTE/state flags");
        auto downgraded16=version16;downgraded16.replace(0,std::string("CSPARK_TASK 16").size(),"CSPARK_TASK 15");
        rejects([&]{cspark::decode_task_spec(downgraded16);},"ANY Join accepted Task v15 downgrade");
        any.native_fragment->window=false;any.native_fragment->window_frames=false;
        any.native_fragment->composition=false;any.native_fragment->state_codec=false;
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(any)))==cspark::encode_task_spec(any),
            "plain ANY Join Task v16 roundtrip");
        for(unsigned which=0;which<5;++which) {
            auto bad=any;
            if(which==0)bad.native_fragment->any_join=false;
            if(which==1)bad.native_fragment->format_version=9;
            if(which==2)bad.native_fragment->partitioning={cspark::NativePartitionScope::HashJoin,{{1,1},{1,1}}};
            if(which==3)bad.native_fragment->window_frames=true;
            if(which==4)bad.native_fragment->partitioning.keys={{1,1}};
            rejects([&]{cspark::encode_task_spec(bad);},"invalid complete ANY Join capability");
        }
        auto sets=frames;sets.native_fragment->format_version=11;sets.native_fragment->set_operations=true;
        sets.native_fragment->any_join=true;
        const auto version18=cspark::encode_task_spec(sets);
        require(version18.rfind("CSPARK_TASK 18\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(version18))==version18,
            "native set operations Task18 roundtrip preserves graph capabilities");
        auto downgrade18=version18;downgrade18.replace(0,std::string("CSPARK_TASK 18").size(),"CSPARK_TASK 16");
        rejects([&]{cspark::decode_task_spec(downgrade18);},"set operations Task downgrade accepted");
        sets.inputs={{{},0,"file:///fixed/set-input.parquet"}};
        require(cspark::required_task_protocol(sets)==18 && cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(sets)))==cspark::encode_task_spec(sets),
            "set object input reduced graph protocol to Task17");
        auto bad_object_version=cspark::encode_task_spec(sets);bad_object_version.replace(0,std::string("CSPARK_TASK 18").size(),"CSPARK_TASK 17");
        rejects([&]{cspark::decode_task_spec(bad_object_version);},"object Task17 accepted set graph");
        for(unsigned which=0;which<5;++which) {
            auto bad=sets;
            if(which==0)bad.native_fragment->set_operations=false;
            if(which==1)bad.native_fragment->format_version=10;
            if(which==2)bad.native_fragment->composition=false;
            if(which==3)bad.native_fragment->partitioning={cspark::NativePartitionScope::HashDistinct,{{1,1}}};
            if(which==4)bad.native_fragment->window=false;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native set capability");
        }
        auto values=window;values.native_fragment->format_version=12;values.native_fragment->window_values=true;values.native_fragment->window_frames=true;
        const auto version19=cspark::encode_task_spec(values);
        require(version19.rfind("CSPARK_TASK 19\n",0)==0 && cspark::required_task_protocol(values)==19 &&
            cspark::encode_task_spec(cspark::decode_task_spec(version19))==version19,
            "native window values Task19 HashWindow roundtrip");
        auto downgrade19=version19;downgrade19.replace(0,std::string("CSPARK_TASK 19").size(),"CSPARK_TASK 18");
        rejects([&]{cspark::decode_task_spec(downgrade19);},"window values accepted Task18 downgrade");
        auto combined_values=sets;combined_values.native_fragment->format_version=12;combined_values.native_fragment->window_values=true;
        const auto combined19=cspark::encode_task_spec(combined_values);
        require(cspark::required_task_protocol(combined_values)==19 &&
            cspark::encode_task_spec(cspark::decode_task_spec(combined19))==combined19,
            "window values lost set/ANY/frame/CTE/state flags or URI capability");
        for(unsigned which=0;which<6;++which) {
            auto bad=values;
            if(which==0)bad.native_fragment->window_values=false;
            if(which==1)bad.native_fragment->window=false;
            if(which==2)bad.native_fragment->format_version=9;
            if(which==3)bad.native_fragment->partitioning={cspark::NativePartitionScope::HashJoin,{{1,1},{1,1}}};
            if(which==4)bad.native_fragment->composition=true;
            if(which==5)bad.native_fragment->set_operations=true;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid extended window values capability");
        }
        auto ranges=values;ranges.native_fragment->format_version=13;ranges.native_fragment->window_ranges=true;
        const auto version20=cspark::encode_task_spec(ranges);
        require(version20.rfind("CSPARK_TASK 20\n",0)==0 && cspark::required_task_protocol(ranges)==20 &&
            cspark::encode_task_spec(cspark::decode_task_spec(version20))==version20,
            "native typed RANGE Task20 HashWindow roundtrip");
        auto downgrade20=version20;downgrade20.replace(0,std::string("CSPARK_TASK 20").size(),"CSPARK_TASK 19");
        rejects([&]{cspark::decode_task_spec(downgrade20);},"RANGE offsets accepted Task19 downgrade");
        auto combined_ranges=combined_values;combined_ranges.native_fragment->format_version=13;combined_ranges.native_fragment->window_ranges=true;
        const auto combined20=cspark::encode_task_spec(combined_ranges);
        require(cspark::required_task_protocol(combined_ranges)==20 &&
            cspark::encode_task_spec(cspark::decode_task_spec(combined20))==combined20,
            "RANGE offsets lost value/set/ANY/frame/CTE/state flags or URI capability");
        auto plain_ranges=ranges;plain_ranges.native_fragment->window_values=false;
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(plain_ranges)))==cspark::encode_task_spec(plain_ranges),
            "plain RANGE window incorrectly requires value-function flag");
        for(unsigned which=0;which<7;++which) {
            auto bad=ranges;
            if(which==0)bad.native_fragment->window_ranges=false;
            if(which==1)bad.native_fragment->window=false;
            if(which==2)bad.native_fragment->window_frames=false;
            if(which==3)bad.native_fragment->format_version=12;
            if(which==4)bad.native_fragment->partitioning={cspark::NativePartitionScope::HashJoin,{{1,1},{1,1}}};
            if(which==5)bad.native_fragment->composition=true;
            if(which==6)bad.native_fragment->set_operations=true;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid typed RANGE capability");
        }
        auto global_window=window;global_window.native_fragment->partitioning={};
        global_window.native_fragment->composition=true;global_window.native_fragment->state_codec=true;
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(global_window)))==cspark::encode_task_spec(global_window),
            "complete window composition/state codec roundtrip");
        for(unsigned which=0;which<7;++which) {
            auto bad=window;
            if(which==0)bad.native_fragment->window=false;
            if(which==1)bad.native_fragment->partitioning.keys.clear();
            if(which==2)bad.native_fragment->partitioning.scope=cspark::NativePartitionScope::RowLocal;
            if(which==3)bad.native_fragment->format_version=7;
            if(which==4)bad.native_fragment->state_codec=true;
            if(which==5)bad.native_fragment->composition=true;
            if(which==6)bad.native_fragment->partitioning.keys[0].field=999;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native window partition capability");
        }
        auto old_window=aggregate;old_window.native_fragment->window=true;
        rejects([&]{cspark::encode_task_spec(old_window);},"window graph accepted old fragment format");
        auto downgraded13=version13;downgraded13.replace(0,std::string("CSPARK_TASK 13").size(),"CSPARK_TASK 12");
        rejects([&]{cspark::decode_task_spec(downgraded13);},"HashDistinct accepted Task v12 downgrade");
        for(unsigned which=0;which<6;++which) {
            auto bad=distinct;
            if(which==0)bad.native_fragment->composition=false;
            if(which==1)bad.native_fragment->partitioning.keys.clear();
            if(which==2)bad.native_fragment->partitioning.scope=cspark::NativePartitionScope::Single;
            if(which==3)bad.native_fragment->format_version=6;
            if(which==4)bad.native_fragment->state_codec=true;
            if(which==5)bad.native_fragment->partitioning.keys[0].field=999;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid distributed DISTINCT contract");
        }
        auto downgraded12=version12;downgraded12.replace(0,std::string("CSPARK_TASK 12").size(),"CSPARK_TASK 11");
        rejects([&]{cspark::decode_task_spec(downgraded12);},"composition accepted Task v11 downgrade");
        auto missing_composition=composition;missing_composition.native_fragment->composition=false;
        rejects([&]{cspark::encode_task_spec(missing_composition);},"format6 without composition capability accepted");
        auto unsafe_composition=composition;unsafe_composition.native_fragment->partitioning.scope=cspark::NativePartitionScope::RowLocal;
        rejects([&]{cspark::encode_task_spec(unsafe_composition);},"composition accepted partition-local scope");
        auto old_composition=aggregate;old_composition.native_fragment->composition=true;
        rejects([&]{cspark::encode_task_spec(old_composition);},"composition accepted old fragment format");
        auto downgraded11=version11;downgraded11.replace(0,std::string("CSPARK_TASK 11").size(),"CSPARK_TASK 10");
        rejects([&]{cspark::decode_task_spec(downgraded11);},"native local Top-N accepted Task v10 downgrade");
        auto final_topn=candidates;final_topn.native_fragment->state_codec=false;
        final_topn.native_fragment->partitioning={cspark::NativePartitionScope::Single,{}};
        final_topn.native_fragment->topn=cspark::NativeTopNContract{cspark::NativeTopNRole::Global,4,3,{{0,true,false}}};
        require(cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(final_topn)))==cspark::encode_task_spec(final_topn),"native global Top-N Task v11 roundtrip");
        for(unsigned which=0;which<6;++which) {
            auto bad=candidates;
            if(which==0)bad.native_fragment->topn->offset=1;
            if(which==1)bad.native_fragment->topn->limit=0;
            if(which==2)bad.native_fragment->topn->keys[0].column_index=1;
            if(which==3)bad.native_fragment->partitioning={cspark::NativePartitionScope::Single,{}};
            if(which==4)bad.native_fragment->topn.reset();
            if(which==5)bad.native_fragment->format_version=3;
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native Top-N contract accepted");
        }
        states.native_fragment->format_version=2;
        rejects([&]{cspark::encode_task_spec(states);},"partial state accepted native format 2");
        auto invalid=partitioned;invalid.output_ports[0].key_field=999;
        rejects([&]{cspark::encode_task_spec(invalid);},"native Hash nonexistent field");
        invalid=partitioned;invalid.output_ports[0].buckets=4097;
        rejects([&]{cspark::encode_task_spec(invalid);},"native Hash excessive buckets");
        invalid=partitioned;invalid.native_fragment->partitioning.scope=cspark::NativePartitionScope::HashJoin;
        rejects([&]{cspark::encode_task_spec(invalid);},"native Join missing keys");
        for (unsigned which=0;which<8;++which) {
            auto bad=native;
            if(which==0)bad.local_plan=cspark::LocalPlan{};
            if(which==1)bad.native_fragment->build_id="another-build";
            if(which==2)bad.native_fragment->sources[0].identity.clear();
            if(which==3)bad.input_ports[0].inputs.push_back(0);
            if(which==4)bad.inputs[0].range=cspark::ParquetReadRange{2,2};
            if(which==5)bad.output_ports[0].layout=cspark::OutputLayout::Hash;
            if(which==6)bad.native_fragment->payload.assign(1024*1024+1,'x');
            if(which==7)bad.table_output=cspark::TableOutput{1,columns};
            rejects([&]{cspark::encode_task_spec(bad);},"invalid native task contract");
        }
        auto ranged=native;ranged.inputs[0].range=cspark::ParquetReadRange{1,3};
        const auto ranged_wire=cspark::encode_task_spec(ranged);
        require(ranged_wire.rfind("CSPARK_TASK 25\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(ranged_wire))==ranged_wire,
            "native range Task25 roundtrip");
        auto old_range=ranged_wire;old_range.replace(0,std::string("CSPARK_TASK 25").size(),"CSPARK_TASK 24");
        rejects([&]{cspark::decode_task_spec(old_range);},"native range Task24 downgrade");
        ranged.table_output=cspark::TableOutput{0,ranged.native_fragment->output_schema};
        require(cspark::required_task_protocol(ranged)==25,"native range table output capability lost");
        ranged.inputs[0].path.clear();ranged.inputs[0].bytes=0;ranged.inputs[0].uri="s3://bucket/fixed.parquet";
        require(cspark::required_task_protocol(ranged)==25 && cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(ranged)))==cspark::encode_task_spec(ranged),
            "native object range table Task25 roundtrip");
        auto generator=native;generator.native_fragment->format_version=16;generator.native_fragment->generators=true;
        const auto generator_wire=cspark::encode_task_spec(generator);
        require(generator_wire.rfind("CSPARK_TASK 24\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(generator_wire))==generator_wire,
            "native generator Task24 roundtrip");
        auto old_generator=generator_wire;old_generator.replace(0,std::string("CSPARK_TASK 24").size(),"CSPARK_TASK 23");
        rejects([&]{cspark::decode_task_spec(old_generator);},"generator Task23 downgrade");
        auto bad_generator=generator;bad_generator.native_fragment->generators=false;
        rejects([&]{cspark::encode_task_spec(bad_generator);},"generator missing feature flag");
        bad_generator=generator;bad_generator.native_fragment->format_version=15;
        rejects([&]{cspark::encode_task_spec(bad_generator);},"generator old graph format");
        generator.table_output=cspark::TableOutput{0,generator.native_fragment->output_schema};
        require(cspark::required_task_protocol(generator)==24 &&
            cspark::encode_task_spec(cspark::decode_task_spec(cspark::encode_task_spec(generator)))==cspark::encode_task_spec(generator),
            "generator table output lost Task24 capability");
        auto sink=native;sink.table_output=cspark::TableOutput{0,native.native_fragment->output_schema};
        for(auto &field:sink.table_output->schema){field.id+=100;field.name="target_"+field.name;field.nullable=false;}
        const auto sink_wire=cspark::encode_task_spec(sink);
        require(sink_wire.rfind("CSPARK_TASK 23\n",0)==0 && cspark::encode_task_spec(cspark::decode_task_spec(sink_wire))==sink_wire,
            "native table intent Task23 roundtrip");
        auto old_sink=sink_wire;old_sink.replace(0,std::string("CSPARK_TASK 23").size(),"CSPARK_TASK 22");
        rejects([&]{cspark::decode_task_spec(old_sink);},"native table intent Task22 downgrade");
        auto bad_sink=sink;bad_sink.table_output->schema[0].type={cspark::TypeKind::Varchar};
        rejects([&]{cspark::encode_task_spec(bad_sink);},"native table target type mismatch");
        bad_sink=sink;bad_sink.table_output->schema.pop_back();
        rejects([&]{cspark::encode_task_spec(bad_sink);},"native table target width mismatch");
        // Typed RPC values must preserve the independent saved Task contract,
        // including binary payload bytes; they are not text Task RPC wrappers.
        const auto state_values=cspark::decode_task_spec(version9);
        auto literal_values=native;literal_values.native_fragment->format_version=14;literal_values.native_fragment->values=true;
        auto closed_query=literal_values;closed_query.native_fragment->format_version=15;closed_query.native_fragment->subqueries=true;
        for(const auto &value:std::vector<cspark::TaskSpec>{native,object,partitioned,aggregate,state_values,reused,broadcast,map,skew,wide,range,candidates,final_topn,composition,distinct,window,frames,any,sets,values,combined_values,ranges,combined_ranges,literal_values,closed_query,generator,ranged,sink}){
            const auto typed=cspark::protobuf::to_wire(value);
            require(typed.has_native_fragment() && typed.native_fragment().payload()==value.native_fragment->payload,"typed RPC dropped native binary payload");
            require(cspark::encode_task_spec(cspark::protobuf::from_wire(typed))==cspark::encode_task_spec(value),"typed RPC changed native Task value contract");
        }
        require(cspark::encode_remote_task(cspark::protobuf::from_wire(cspark::protobuf::to_wire(remote)))==encoded,"typed RPC lost native Remote envelope");
        auto unknown_scope=cspark::protobuf::to_wire(range);unknown_scope.mutable_native_fragment()->mutable_partitioning()->set_scope(static_cast<cspark::wire::NativePartitionScopeValue>(99));rejects([&]{(void)cspark::protobuf::from_wire(unknown_scope);},"unknown typed native partition enum");
        auto unknown_topn=cspark::protobuf::to_wire(candidates);unknown_topn.mutable_native_fragment()->mutable_topn()->set_role(static_cast<cspark::wire::NativeTopNRoleValue>(99));rejects([&]{(void)cspark::protobuf::from_wire(unknown_topn);},"unknown typed native TopN role");
        auto unknown_range=cspark::protobuf::to_wire(range);unknown_range.mutable_native_fragment()->mutable_range()->set_role(static_cast<cspark::wire::NativeRangeRoleValue>(99));rejects([&]{(void)cspark::protobuf::from_wire(unknown_range);},"unknown typed native Range role");
        auto missing_partition=cspark::protobuf::to_wire(range);missing_partition.mutable_native_fragment()->clear_partitioning();rejects([&]{(void)cspark::protobuf::from_wire(missing_partition);},"typed native missing partition contract");
        auto mixed_legacy=cspark::protobuf::to_wire(native);mixed_legacy.GetReflection()->MutableUnknownFields(&mixed_legacy)->AddLengthDelimited(8,"retired SQL payload");rejects([&]{(void)cspark::protobuf::from_wire(mixed_legacy);},"typed native with legacy computation");
        auto mixed_local=cspark::protobuf::to_wire(native);mixed_local.mutable_local_plan();rejects([&]{(void)cspark::protobuf::from_wire(mixed_local);},"typed native with second LocalPlan");
        auto broken=wire;broken.replace(0,std::string("CSPARK_TASK 6").size(),"CSPARK_TASK 5");
        rejects([&]{cspark::decode_task_spec(broken);},"native payload downgraded to old protocol");
        broken=wire;const auto start=broken.find("00ff");require(start!=std::string::npos,"hex fixture absent");broken[start]='g';
        rejects([&]{cspark::decode_task_spec(broken);},"invalid native hex");
    }
    {
        const auto historical=cspark::test::historical_publication_task_fixture();
        require(historical.identity==cspark::TaskIdentity{"publish",0,0,0} && historical.inputs.empty() &&
            historical.output_directory=="/ignored" && historical.table_output &&
            historical.table_output->schema==cspark::raw_schema(),"historical publication receipt lost identity or table contract");
        auto wire=cspark::encode_task_spec(historical);
        require(wire.rfind("CSPARK_TASK 4\n",0)==0,"historical publication Task version changed");
        const std::string tag="CSPARK_LOCAL_PLAN 52";
        const auto offset=wire.find(tag);require(offset!=std::string::npos,"historical publication plan version changed");
        wire.replace(offset,tag.size(),"CSPARK_LOCAL_PLAN 71");
        rejects([&]{cspark::decode_task_spec(wire);},"malformed historical publication plan admitted");
    }
    {
        cspark::LocalPlan empty;empty.version=35;cspark::LocalPlanNode node;node.id=1;node.kind=cspark::LocalNodeKind::Empty;node.schema={{1,"value",{},true}};
        empty.nodes={node};empty.outputs={{0,1,true}};cspark::TaskSpec spec;spec.identity={"empty",0,0,0};spec.operation=TaskOperation::LocalPlan;
        spec.output_directory=root/"empty-output";spec.local_plan=empty;spec.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
        const auto wire=cspark::encode_task_spec(spec);require(cspark::encode_task_spec(cspark::decode_task_spec(wire))==wire,"zero-input typed task roundtrip");
        cspark::RemoteTask remote;remote.spec=spec;const auto encoded=cspark::encode_remote_task(remote);
        require(cspark::encode_remote_task(cspark::decode_remote_task(encoded))==encoded,"zero-input remote task roundtrip");
        auto bad=spec;bad.local_plan->version=34;rejects([&]{cspark::validate_task_spec(bad);},"old zero-input fragment");
        bad=spec;bad.operation=TaskOperation::LocalPlan;bad.local_plan.reset();rejects([&]{cspark::validate_task_spec(bad);},"missing zero-input computation");
    }

    const auto input = root / "input 'quotes' \\ file.parquet";
    save(input, "input");
    cspark::TaskSpec spec;
    spec.identity = {"query \"one\"\nsecond line", 3, 8, 2};
    spec.inputs = {{input, fs::file_size(input)}};
    spec.local_plan=cspark::test::aggregate_fragment();
    spec.input_ports={{0,{0}}};spec.output_ports={{0,cspark::OutputLayout::Hash,2,0,1}};
    spec.output_directory = root / "output";
    remote_envelope_tests(spec);
    const auto task_file = root / "sample.task";
    cspark::write_task_spec(task_file, spec);
    const auto decoded = cspark::read_task_spec(task_file);
    require(decoded.identity == spec.identity && cspark::encode_local_plan(*decoded.local_plan) == cspark::encode_local_plan(*spec.local_plan) &&
            decoded.inputs.size() == 1 && decoded.inputs[0].path == input && decoded.inputs[0].bytes == 5 &&
            decoded.output_directory == spec.output_directory && decoded.output_ports[0].buckets == 2,
            "task serialization lost fields");
    rejects([&] { cspark::write_task_spec(task_file, spec); }, "task overwrite");

    const auto original = read(task_file);
    const auto broken = root / "broken.task";
    auto invalid = [&](const std::string &from, const std::string &to) {
        auto text = original;
        const auto start = text.find(from);
        require(start != std::string::npos, "bad malformed fixture");
        text.replace(start, from.size(), to);
        save(broken, text);
        rejects([&] { cspark::read_task_spec(broken); }, from);
    };
    invalid("CSPARK_TASK 2", "CSPARK_TASK 1");
    invalid("attempt 2", "attempt -1");
    invalid("attempt 2", "attempt 4294967296");
    invalid("port 0 1 2 0 1", "port 0 1 0 0 1");
    invalid("operation local_plan", "operation partial_sum");
    invalid("inputs 1", "inputs 10001");
    save(broken, original + "unexpected\n");
    rejects([&] { cspark::read_task_spec(broken); }, "trailing data");
    save(broken, original.substr(0, original.find("inputs")));
    rejects([&] { cspark::read_task_spec(broken); }, "truncated task");
    auto duplicate_input = spec;
    duplicate_input.inputs.push_back(spec.inputs[0]);
    rejects([&] { cspark::validate_task_spec(duplicate_input); }, "duplicate inputs");

    fs::create_directory(spec.output_directory);
    rejects([&] { cspark::accept_result(spec); }, "missing committed manifest");
    const auto left = spec.output_directory / "named-left.parquet";
    const auto right = spec.output_directory / "named-right.parquet";
    save(left, "left"); save(right, "right");
    cspark::ResultManifest manifest{spec.identity, spec.operation, {{0, left, 10, 4}, {1, right, 20, 5}}};
    const auto manifest_file = spec.output_directory / "manifest.txt";
    auto install = [&](const cspark::ResultManifest &value) {
        fs::remove(manifest_file);
        cspark::write_result_manifest(manifest_file, value);
    };
    install(manifest);
    auto accepted = cspark::accept_result(spec);
    require(accepted.outputs[1].rows == 20 && accepted.outputs[1].bytes == 5, "manifest lost metadata");
    auto altered = manifest;
    altered.identity.attempt_id++;
    install(altered);
    rejects([&] { cspark::accept_result(spec); }, "different attempt result");
    altered = manifest; altered.identity.query_id = "other-query"; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "different query result");
    altered = manifest; altered.identity.task_id++; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "different task result");
    altered = manifest; altered.identity.stage_id++; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "different stage result");
    altered = manifest; altered.operation = static_cast<TaskOperation>(0);
    rejects([&] { cspark::encode_result_manifest(altered); }, "retired operation result");
    altered = manifest; altered.outputs.pop_back(); install(altered);
    rejects([&] { cspark::accept_result(spec); }, "missing partition");
    altered = manifest; altered.outputs[1].partition = 0; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "duplicate partition");
    altered = manifest; altered.outputs[1].partition = 2; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "out-of-range partition");
    altered = manifest; altered.outputs[1].path = left; altered.outputs[1].bytes = 4; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "duplicate result file");
    altered = manifest; altered.outputs[1].path = input; install(altered);
    rejects([&] { cspark::accept_result(spec); }, "file outside task output directory");
    install(manifest);
    save(right, "resized");
    rejects([&] { cspark::accept_result(spec); }, "resized result file");
    fs::remove(right);
    rejects([&] { cspark::accept_result(spec); }, "missing result file");
    rejects([&] { cspark::test::selected_partition({accepted, accepted}, 0); }, "multiple selected producer attempts");
    rejects([&] { cspark::test::selected_partition({accepted}, 2); }, "missing selected partition");
    auto other = accepted; other.identity.query_id = "another query"; other.identity.task_id++;
    rejects([&] { cspark::test::selected_partition({accepted, other}, 0); }, "mixed query producers");
    other = accepted; other.identity.stage_id++;
    rejects([&] { cspark::test::selected_partition({accepted, other}, 0); }, "mixed stage producers");
    save(manifest_file, "CSPARK_RESULT 2\n");
    rejects([&] { cspark::read_result_manifest(manifest_file); }, "truncated result manifest");
    save(manifest_file, "CSPARK_RESULT 1\nquery \"q\"\nstage 0\ntask 0\nattempt 0\noperation partial_sum\nstatus failed\noutputs 0\n");
    rejects([&] { cspark::read_result_manifest(manifest_file); }, "failed result status");
    std::cout << "PASS protocol roundtrip, malformed data, identity, partition and file validation\n";
}

cspark::NativeTaskFragment execution_fragment(bool final = false, int64_t scale = 1, bool fail = false) {
    using namespace cspark;
    const auto schema = final ? partial_sum_schema() : raw_schema();
    const TableDefinition source({"/fixture/input.parquet"},schema);
    auto query = test::scan_query_fixture("task_input",source);
    auto &block = query.native_blocks.front(); block.aggregation = true;
    const auto key = test::query_column(query,1,schema[0].name);
    block.groups = {key};
    auto argument = test::query_column(query,1,schema[1].name);
    if (scale != 1) argument = arithmetic_expression(ExpressionKind::Multiply,argument,integer_expression(scale));
    const DataType decimal{TypeKind::Decimal,38,0};
    block.aggregates = {{"sum",decimal,{cast_expression(argument,decimal)}}};
    auto sum = test::aggregate_reference(decimal,1);
    if (fail) sum = cast_expression(arithmetic_expression(ExpressionKind::Add,cast_expression(sum,DataType{}),
        integer_expression(std::numeric_limits<int64_t>::max())),decimal);
    test::query_outputs(query,{{"user_id",key},{final ? "total" : "partial_sum",sum}});
    return test::fixed_task_fragment(query,{{"task_input",source}});
}

void execution_tests(const fs::path &root) {
    cspark::DuckDBExecutor fixture((root / "fixture-spill").string());
    const auto input = root / "real-input.parquet";
    fixture.query("COPY (SELECT i::BIGINT AS user_id, i::BIGINT AS amount FROM range(13) t(i)) TO " +
                  cspark::sql_string(input.string()) + " (FORMAT PARQUET)");
    cspark::TaskSpec spec;
    spec.identity = {"execution", 0, 0, 0};
    spec.inputs = {{input, fs::file_size(input)}};
    spec.native_fragment=execution_fragment(false,2);
    spec.input_ports={{spec.native_fragment->sources.at(0).port,{0}}};spec.output_ports={{0,cspark::OutputLayout::Hash,3,0,1}};
    spec.output_directory = root / cspark::task_name(spec.identity);
    cspark::execute_task(spec);
    const auto old = cspark::accept_result(spec);
    uint64_t rows = 0;
    for (const auto &output : old.outputs) {
        rows += output.rows;
        require(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM read_parquet(" + cspark::sql_string(output.path.string()) + ")") ==
                static_cast<int64_t>(output.rows), "manifest row count differs from actual file");
    }
    require(rows == 13 && old.outputs.size() == 3, "partition count/row accounting mismatch");
    rejects([&] { cspark::execute_task(spec); }, "reexecution overwriting a committed attempt");
    spec.identity.attempt_id = 1;
    spec.output_directory = root / cspark::task_name(spec.identity);
    spec.native_fragment=execution_fragment(false,3);
    cspark::execute_task(spec);
    const auto selected = cspark::accept_result(spec);
    rejects([&] { cspark::test::selected_partition({old, selected}, 0); }, "both attempts for one logical producer");

    // Neither an old committed attempt nor an unlisted file may enter downstream input.
    fixture.query("COPY (SELECT 0::BIGINT AS user_id, 99999::DECIMAL(38,0) AS partial_sum) TO " +
                  cspark::sql_string((spec.output_directory / "unlisted.parquet").string()) + " (FORMAT PARQUET)");
    cspark::TaskSpec reducer;
    reducer.identity = {"execution", 1, 0, 0};
    reducer.operation = TaskOperation::LocalPlan;
    reducer.inputs = cspark::test::selected_partition({selected}, 0);
    reducer.output_directory = root / cspark::task_name(reducer.identity);
    reducer.native_fragment=execution_fragment(true);
    reducer.input_ports={{reducer.native_fragment->sources.at(0).port,{0}}};reducer.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
    cspark::execute_task(reducer);
    const auto final = cspark::accept_result(reducer);
    require(final.outputs.size() == 1, "wrong reducer output metadata");
    const auto expected="SELECT user_id,CAST(SUM(amount)*3 AS DECIMAL(38,0)) AS total FROM read_parquet("+
        cspark::sql_string(input.string())+") WHERE hash(user_id)%3=0 GROUP BY user_id";
    const auto actual="SELECT * FROM read_parquet("+cspark::sql_string(final.outputs[0].path.string())+")";
    require(scalar(fixture,"SELECT COUNT(*)::BIGINT FROM (("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+
        actual+" EXCEPT ALL "+expected+")) differences")==0,"stale or unlisted output entered reducer");

    cspark::TaskSpec sink;
    sink.identity = {"table-write", 2, 1, 0}; sink.operation = TaskOperation::LocalPlan;
    sink.inputs = {{input, fs::file_size(input)}};
    auto target=cspark::raw_schema();target[0].id=17;target[1].id=29;
    const cspark::TableDefinition source({input},cspark::raw_schema());
    const auto sink_query=cspark::test::scan_query_fixture("table_input",source);
    sink.native_fragment=cspark::test::fixed_task_fragment(sink_query,{{"table_input",source}});
    sink.input_ports={{sink.native_fragment->sources.at(0).port,{0}}};sink.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};sink.table_output=cspark::TableOutput{0,target};
    sink.output_directory=root/"table-write";
    sink = cspark::decode_task_spec(cspark::encode_task_spec(sink));
    cspark::RemoteTask table_request;
    table_request.spec = sink;
    table_request.files.push_back({{"127.0.0.1", 1234}, "input", fs::file_size(input), {}, {}});
    table_request.files[0].origin=cspark::InputOrigin::ExchangeOutput;
    table_request.input_sha256={{0,std::string(64,'a')}};
    const auto encoded_table = cspark::encode_remote_task(table_request);
    require(encoded_table.find("CSPARK_REMOTE 8") == 0 &&
        cspark::encode_remote_task(cspark::decode_remote_task(encoded_table)) == encoded_table,"typed table envelope changed");
    auto retired_context=encoded_table;
    retired_context.replace(retired_context.rfind("native_write"),std::string::npos,"native_write \"retired\"\n");
    rejects([&]{cspark::decode_remote_task(retired_context);},"retired native context in Remote8");
    auto retired_wire=cspark::protobuf::to_wire(table_request);
    retired_wire.GetReflection()->MutableUnknownFields(&retired_wire)->AddLengthDelimited(5,"retired");
    rejects([&]{cspark::protobuf::from_wire(retired_wire);},"retired native context in protobuf");
    cspark::execute_task(sink);
    const auto written = cspark::accept_result(sink);
    require(written.outputs.size() == 1 && written.outputs[0].rows == 13, "table sink row count wrong");
    require(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM parquet_schema(" + cspark::sql_string(written.outputs[0].path.string()) +
        ") WHERE (name='user_id' AND field_id=17) OR (name='amount' AND field_id=29)") == 2, "sink lost table field IDs");
    rejects([&] { cspark::execute_task(sink); }, "duplicate table attempt publication");
    sink.identity.attempt_id = 1; sink.output_directory = root / "empty-table-write";
    sink.inputs = {{{}, 0, {}, true}};
    cspark::execute_task(sink);
    const auto empty_sink = cspark::accept_result(sink);
    require(empty_sink.outputs.size() == 1 && empty_sink.outputs[0].rows == 0, "empty table sink failed");
    rejects([&] { cspark::test::selected_partition({written, empty_sink}, 0); }, "two table write attempts selected");
    sink.table_output->schema[0].id = UINT32_MAX;
    rejects([&] { cspark::encode_task_spec(sink); }, "oversized table field ID");
    sink.table_output->schema[0].id = 17; sink.table_output->schema[0].nullable = false;
    sink.identity.attempt_id = 2; sink.output_directory = root / "invalid-table-write";
    sink.inputs.clear();sink.input_ports.clear();
    cspark::NativeQuery null_query;null_query.native_query_version=19;null_query.native_root=1;
    null_query.relational=cspark::LogicalPlan{};null_query.native_blocks={cspark::NativeQueryBlock{}};
    cspark::test::query_outputs(null_query,{{"user_id",cspark::cast_expression(cspark::null_expression(),target[0].type)},
        {"amount",cspark::integer_expression(1)}});
    sink.native_fragment=cspark::test::fixed_task_fragment(null_query,{});
    rejects([&] { cspark::execute_task(sink); }, "required table column NULL");
    require(!fs::exists(sink.output_directory), "invalid table sink published");
    auto invalid = spec;
    invalid.identity.attempt_id = 2;
    invalid.output_directory = root / cspark::task_name(invalid.identity);
    invalid.native_fragment=execution_fragment(false,3,true);
    rejects([&] { cspark::execute_task(invalid); }, "typed execution error");
    require(!fs::exists(invalid.output_directory), "failed task published committed output");
    require(!fs::exists(fs::path(invalid.output_directory.string() + ".tmp") / "manifest.txt"),
            "failed task published successful manifest");
    invalid = spec; invalid.identity.attempt_id = 3;
    invalid.output_directory = root / cspark::task_name(invalid.identity);
    invalid.inputs[0].bytes++;
    rejects([&] { cspark::execute_task(invalid); }, "resized task input");
    require(!fs::exists(invalid.output_directory), "invalid input published committed output");
    std::cout << "PASS typed fragments, three partitions, row counts, attempt selection and failed publication\n";
}
} // namespace

void result_fixture_messages() {
    cspark::wire::FetchBatchResponse pending;pending.set_sequence(7);pending.set_pending(true);
    require(cspark::test_rpc::result_pending(pending.SerializeAsString(),7),"typed pending fixture response");
    rejects([&]{cspark::test_rpc::result_pending(pending.SerializeAsString(),8);},"pending fixture sequence mismatch");
    cspark::wire::FetchBatchResponse ready;
    auto *batch=ready.mutable_batch();batch->set_sequence(0);batch->set_columns(1);batch->set_end(true);
    batch->add_rows()->add_cells();
    const auto value=cspark::test_rpc::result_batch(ready.SerializeAsString(),{1,256});
    require(value.end && value.rows.size()==1 && !value.rows[0][0],"typed batch fixture NULL response");
    cspark::wire::FetchBatchResponse failed;
    failed.mutable_error()->set_sqlstate("22003");failed.mutable_error()->set_message("overflow");
    rejects([&]{cspark::test_rpc::result_batch(failed.SerializeAsString(),{1,256});},"typed fixture error response");
}

int main() {
    const auto root = fs::temp_directory_path() / ("cspark tasks 'quoted'-" + std::to_string(getpid()));
    try {
        require(fs::create_directory(root), "test root already exists");
        result_fixture_messages();
        protocol_tests(root);
        execution_tests(root);
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nArtifacts: " << root << '\n';
        return 1;
    }
    fs::remove_all(root);
    return 0;
}
