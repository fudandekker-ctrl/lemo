#include "lemo/common/wire_namespace.hpp"
void native_broadcast_metadata_cases() {
    auto task=make_remote_task_snapshot(broadcast_task_value());
    auto binding=protobuf::definition_binding_to_wire(task);
    auto metadata=protobuf::take_broadcast_metadata(binding);
    auto native=protobuf::make_checked_broadcast_metadata(*metadata,binding,task.spec.computation_base);
    check(native->matches(*metadata) && native->bytes()>0,"native metadata lost exact inline representation");
    const auto equivalent=[&](const wire::RemoteTask &partial,const auto &base,const auto &description,const auto &wire_metadata) {
        auto full=partial;protobuf::restore_broadcast_metadata(full,wire_metadata);
        const auto expected=make_remote_task_snapshot(protobuf::definition_binding_from_wire(full,base));
        const auto actual=protobuf::checked_broadcast_binding_from_wire(partial,base,description);
        check(encode_remote_task(actual)==encode_remote_task(expected),"native restoration differs from complete codec");
        check(!actual.broadcast_description,"Worker metadata leaked a Master descriptor/lease into Attempt");
    };
    equivalent(binding,task.spec.computation_base,*native,*metadata);
    auto dynamic=binding;dynamic.mutable_spec()->mutable_identity()->set_task_id(42);
    dynamic.mutable_spec()->mutable_identity()->set_attempt_id(3);dynamic.mutable_spec()->set_result_port(0);
    equivalent(dynamic,task.spec.computation_base,*native,*metadata);
    // The cache is not tied to the first computation or its total input count.
    const StorageSchema schema=task.broadcasts[0].schema;
    const TableDefinition source({"/fixture/input.parquet"},logical_scalar_schema(schema));
    const TableCatalog tables{{"left",source},{"right",source}};
    auto joined_query=test::scan_query_fixture("left",source);
    TableDefinition fixed({},logical_scalar_schema(schema));fixed.snapshot=source.snapshot;
    joined_query.relational->relations.push_back({2,"right","r",fixed});
    auto &block=joined_query.native_blocks[0];block.inputs.push_back({2,0,"r",logical_scalar_schema(schema)});
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,1,2,NativeJoinKind::Inner,
        test::join_key_fixture(test::query_column(joined_query,1,"value"),test::query_column(joined_query,2,"value"))});
    block.join_root=3;
    auto joined=task;joined.spec.computation_base=make_task_computation_base(test::fixed_task_fragment(joined_query,tables));
    const auto &sources=joined.spec.computation_base->fragment().sources;
    check(sources.size()==2 && sources[0].port==task.broadcasts[0].port,"native metadata fixture port mismatch");
    joined.spec.input_ports.push_back({sources[1].port,{1}});
    joined.spec.inputs.push_back({"/network/ordinary.parquet",64});
    joined.files.push_back({{"127.0.0.1",1234},"ordinary",64});
    auto joined_binding=protobuf::definition_binding_to_wire(joined);auto joined_metadata=protobuf::take_broadcast_metadata(joined_binding);
    check(native->matches(*joined_metadata),"ordinary inputs changed shared metadata identity");
    equivalent(joined_binding,joined.spec.computation_base,*native,*joined_metadata);
    joined.spec.inputs.push_back({"/network/ordinary-2.parquet",64});joined.files.push_back(joined.files.back());
    joined.spec.input_ports.back().inputs.push_back(2);
    joined_binding=protobuf::definition_binding_to_wire(joined);joined_metadata=protobuf::take_broadcast_metadata(joined_binding);
    equivalent(joined_binding,joined.spec.computation_base,*native,*joined_metadata);
    const auto rejects=[&](wire::RemoteTask bad) {
        bool rejected=false;try{(void)protobuf::checked_broadcast_binding_from_wire(bad,task.spec.computation_base,*native);}
        catch(const std::exception &){rejected=true;}check(rejected,"native metadata accepted an invalid binding");
    };
    auto bad=binding;bad.mutable_spec()->mutable_identity()->set_query_id("other-query");rejects(bad);
    bad=binding;bad.mutable_spec()->mutable_identity()->set_stage_id(2);rejects(bad);
    bad=binding;bad.mutable_spec()->mutable_input_ports(0)->clear_inputs();rejects(bad);
    bad=binding;bad.mutable_files(0)->set_key("inline-conflict");rejects(bad);
    bad=binding;bad.mutable_spec()->mutable_inputs(0)->set_empty(true);rejects(bad);
    bad=binding;*bad.add_broadcasts()=protobuf::definition_binding_to_wire(task).broadcasts(0);rejects(bad);
    bad=binding;auto *digest=bad.add_input_sha256();digest->set_index(0);digest->set_sha256(std::string(64,'a'));rejects(bad);
    bad=binding;digest=bad.add_broadcast_inputs();digest->set_index(0);digest->set_sha256(std::string(64,'a'));rejects(bad);
    bad=binding;bad.mutable_spec()->mutable_inputs(0)->GetReflection()->MutableUnknownFields(bad.mutable_spec()->mutable_inputs(0))->AddVarint(99,1);rejects(bad);
    bad=binding;bad.GetReflection()->MutableUnknownFields(&bad)->AddVarint(3,1);rejects(bad);
    bad=binding;bad.mutable_spec()->GetReflection()->MutableUnknownFields(bad.mutable_spec())->AddVarint(5,1);rejects(bad);
    auto changed=*metadata;changed.mutable_fields()->mutable_files(0)->set_fallback_key("moved");
    check(!native->matches(changed),"native metadata compared digest identity rather than exact content");
    changed=*metadata;changed.mutable_fields()->mutable_broadcasts(0)->set_version(std::string(64,'c'));
    bool rejected=false;try{(void)protobuf::make_checked_broadcast_metadata(changed,binding,task.spec.computation_base);}
    catch(const std::exception &){rejected=true;}check(rejected,"invalid version entered native metadata cache");
    // Preserve the old codec's exact handling of unknown fields inside covered
    // input messages; they must not disappear before inline comparison.
    auto unknown=*metadata;auto *input=unknown.mutable_fields()->mutable_spec()->mutable_inputs(0);
    input->GetReflection()->MutableUnknownFields(input)->AddVarint(99,7);
    auto with_unknown=protobuf::make_checked_broadcast_metadata(unknown,binding,task.spec.computation_base);
    check(with_unknown->matches(unknown) && !with_unknown->matches(*metadata),"native metadata discarded exact unknown fields");
    equivalent(binding,task.spec.computation_base,*with_unknown,unknown);
    // Occurrences remain ordered, including selected empty producers.
    auto repeated=task;repeated.spec.inputs.push_back(task.spec.inputs[0]);repeated.files.push_back(task.files[0]);
    repeated.input_sha256.emplace(1,task.input_sha256.at(0));repeated.broadcast_inputs=repeated.input_sha256;
    repeated.spec.inputs.push_back({{},0,{},true});repeated.files.push_back({});
    repeated.spec.input_ports[0].inputs={0,1,2};auto proof=task.broadcasts[0].blocks[0];proof.input=1;
    repeated.broadcasts[0].blocks.push_back(proof);proof.input=2;proof.producer.task_id=9;
    repeated.broadcasts[0].empty_blocks.push_back(proof);
    repeated.broadcasts[0].version=broadcast_version(repeated,repeated.broadcasts[0]);
    auto repeated_binding=protobuf::definition_binding_to_wire(repeated);auto repeated_metadata=protobuf::take_broadcast_metadata(repeated_binding);
    auto repeated_native=protobuf::make_checked_broadcast_metadata(*repeated_metadata,repeated_binding,repeated.spec.computation_base);
    equivalent(repeated_binding,repeated.spec.computation_base,*repeated_native,*repeated_metadata);
    // Deterministic loading/borrowing/retirement boundaries use the production
    // cache and native decoder without blocking a Worker control thread.
    Environment total("LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES","1048576"),query("LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES","1048576");
    using Cache=worker_detail::TaskMetadataCache<protobuf::CheckedBroadcastMetadata>;
    Cache cache("LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES","LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES");
    Cache::Key key{"registration","owner",task.spec.identity.query_id,"id",task.spec.identity.stage_id};
    auto loading=cache.begin(key,1048576);check(bool(loading) && !cache.begin(key,1048576) && !cache.find(key),"native cache exposed a partial/duplicate loader");
    auto lease=loading->publish(native);loading.reset();
    std::vector<std::future<void>> readers;
    for(unsigned i=0;i<8;++i)readers.push_back(std::async(std::launch::async,[&,hold=lease] {
        equivalent(binding,task.spec.computation_base,*hold.base,*metadata);
    }));
    for(auto &reader:readers)reader.get();readers.clear();
    cache.clear({},task.spec.identity.query_id);
    check(!cache.find(key) && !cache.begin(key,1048576),"native cache returned borrowed quota at Query clear");
    equivalent(binding,task.spec.computation_base,*lease.base,*metadata);
    lease={};loading=cache.begin(key,1048576);check(bool(loading),"native cache leaked final borrow quota");
    cache.clear("replacement-registration");
    check(!loading->publish(native),"retired native loader resurrected registration index");loading.reset();
    auto old=cache.begin(key,1048576);check(bool(old),"native cache abandoned loader leaked capacity");
    cache.clear({},task.spec.identity.query_id);old.reset();
    check(bool(cache.begin(key,1048576)),"failed native loader did not return credit");
}
