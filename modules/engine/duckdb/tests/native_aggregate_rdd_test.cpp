#include "gtest_runner.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;
namespace c=catalyst; namespace e=execution; namespace d=duckdb; namespace a=e::aggregate;
namespace fs=std::filesystem;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){
    try{action();}catch(const std::exception &error){if (std::string(error.what()).find(text) != std::string::npos) return;
        throw std::runtime_error("expected aggregate refusal '" + text + "', got: " + error.what());}
    throw std::runtime_error("expected aggregate refusal: "+text);
}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-aggregate-rdd-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("aggregate fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained aggregate metadata fixture: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove aggregate metadata fixture "<<path<<": "<<error.message();
    }
};
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(bool nocase=false) : database_(nullptr), owner_(NativePlanningConnection::create(std::make_unique<d::Connection>(database_))) {
        if(nocase) {
            auto result=owner_.get()->Query("SET default_collation = 'nocase'");
            if(result->HasError())result->ThrowError();
        }
    }
    d::Connection &connection() override { return *owner_.get(); }
    NativePlanningConnection owner() const {return owner_;}
private: d::DuckDB database_; NativePlanningConnection owner_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native phase Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native phase services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native phase services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services> &value){::Services::validate(value);}
};
}
namespace {
using Counter=test::native_rdd::Counter;
e::PlanningBorrow<const e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        Counter splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
            std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{"orders",fixed}},split));
    auto logical = c::DataSourceV2Relation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

a::AggregateExecRequest request(const a::HashAggregateExec &node) {
    return {node.required_child_distribution_expressions(),node.is_streaming(),node.num_shuffle_partitions(),node.grouping_expressions(),
        node.aggregate_expressions(),node.aggregate_attributes(),node.initial_input_buffer_offset(),node.result_expressions(),node.child()};
}
auto node(const a::AggregateExecRequest &r,a::HashAggregateSupport support) {
    return test::native_rdd::make<a::HashAggregateExec>(r.required_child_distribution_expressions,r.is_streaming,r.num_shuffle_partitions,
        r.grouping_expressions,r.aggregate_expressions,r.aggregate_attributes,r.initial_input_buffer_offset,r.result_expressions,r.child,std::move(support));
}
void sample_aggregate_metadata(const TableDefinition &fixed, bool grouped, double fraction, bool zero_columns = false) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root = util::ThreadContext::bind_root();
        auto context = NativeSparkContext::create_native_safe([] { return util::CallSite{
            "sample aggregate fixture", "complete sampled parent"}; }, NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services = Services::create(context); auto backend = test::native_rdd::backend(services);
        auto splits = Counter::create(); auto scan = physical_scan(fixed,splits);
        e::SparkPlan::Ptr input = scan;
        if (zero_columns) input = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},scan);
        auto sampled = test::native_rdd::make<e::SampleExec>(0.0,fraction,false,int64_t(123),input);
        auto metadata = services->open_compile_session();
        auto count = zero_columns ? bind_native_count_star(metadata->connection())->to_aggregate_expression() :
            bind_native_count(metadata->connection(),sampled->output().at(1))->to_aggregate_expression();
        a::AggUtils::AggregateList calls{count};
        if (!zero_columns) calls.push_back(bind_native_sum(metadata->connection(),sampled->output().at(1))->to_aggregate_expression());
        a::AggUtils::NamedList groups,results;
        if (grouped) { groups.push_back(sampled->output().at(0)); results.push_back(sampled->output().at(0)); }
        results.push_back(test::native_rdd::make<c::Alias>(count->result_attribute(),"n"));
        if (!zero_columns) results.push_back(test::native_rdd::make<c::Alias>(calls[1]->result_attribute(),"s"));
        a::AggUtils utils(test::native_rdd::make<test::native_rdd::PlannerBackend>(dynamic_cast<Compile &>(*metadata).owner()));
        auto planned = utils.plan_aggregate_without_distinct(groups,calls,results,sampled).at(0);
        e::exchange::EnsureRequirementsOptions options; options.num_shuffle_partitions = options.default_num_shuffle_partitions = 2;
        auto prepared = test::native_rdd::make<e::exchange::EnsureRequirements>(true,e::PlanningBorrow<const c::Distribution>{},options)->apply(planned);
        prepared->foreach([&](const e::SparkPlan::Ptr &part) { part->bind_rdd_backend(backend); });
        auto final = test::native_rdd::cast<NativeAggregatePlanningRDD>(prepared->execute());
        auto shuffle = final ? test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent()) : e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        auto partial = shuffle ? test::native_rdd::cast<NativeAggregatePlanningRDD>(shuffle->parent()) : e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
        check(partial && partial->phase_binding()->phase() == c::AggregateMode::Partial &&
            final->phase_binding()->phase() == c::AggregateMode::Final, "Sample aggregate lost actual Partial/Shuffle/Final phases");
        check(partial->get_num_partitions() == 3 && final->get_num_partitions() == (grouped ? 2 : 1) &&
            bool(shuffle->hash_binding()) == grouped, "Sample aggregate changed its source or required Shuffle domain");
        auto compiled = compile_native_rdd_region(*partial);
        check(compiled.computation->required_protocol() == 109 && compiled.computation->region(),
            "Sample Partial lost its composed Task109 computation");
        size_t samples = 0;
        for (const auto &node : compiled.computation->region()->nodes) if (is_native_sample(node.fragment)) {
            ++samples; const auto program = decode_native_sample(node.fragment);
            check(program.sample.seed == 123 && program.sample.partitions == 3 && program.sample.fraction == fraction,
                "Partial changed Sample controls or used its reducer domain");
        }
        check(samples == 1 && compiled.computation->region()->nodes.at(compiled.computation->region()->nodes.size()-1).fragment.partitioning.scope == NativePartitionScope::PartialAggregate,
            "Sample Partial duplicated its sampler or lost the native state-producing body");
        const auto encoded = encode_native_task_fragment(compiled.computation->fragment());
        check(same_native_task_fragment(decode_native_task_fragment(encoded),compiled.computation->fragment()),
            "Sample Partial wire roundtrip changed its state or sampling program");
        auto final_code = compile_native_rdd_region(*final);
        check(final_code.computation->required_protocol() != 109, "Final recompiled its sampled source instead of consuming states");
        const auto &producer = *partial->phase_binding(); const auto &consumer = *final->phase_binding();
        check(producer.states().size() == (zero_columns ? 1U : 2U) && consumer.states().size()==producer.states().size() && producer.buffer_output_ordinals() == consumer.buffer_input_ordinals(),
            "Sample aggregate changed the complete state slot layout");
        for (size_t i = 0; i < producer.states().size(); ++i)
            check(producer.states().at(i)->equals(*consumer.states().at(i)), "Sample Final changed native state identity");
        execution::seal_native_rdd_compute(partial);
        check(splits.value() == 1, "Sample Partial sealing replanned the fixed input splits");
    });
    heap.collect(); heap.close();
}

// mixed: 0 = DISTINCT only, 1 = with COUNT(*), 2 = with COUNT(value), 3 = with COUNT(other_value).
void sample_distinct_metadata(const TableDefinition &fixed, bool grouped, double fraction, unsigned mixed = 0) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root = util::ThreadContext::bind_root();
        auto context = NativeSparkContext::create_native_safe([] { return util::CallSite{
            "Sample DISTINCT fixture", "complete sampled LocalKeys input"}; },NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services = Services::create(context); auto backend = test::native_rdd::backend(services);
        auto splits = Counter::create(); auto scan = physical_scan(fixed,splits);
        auto sampled = test::native_rdd::make<e::SampleExec>(0.0,fraction,false,int64_t(123),scan);
        auto metadata = services->open_compile_session(); const auto value = sampled->output().at(1);
        auto count = test::native_rdd::make<c::AggregateExpression>(bind_native_count(metadata->connection(),value),c::AggregateMode::Complete,true);
        a::AggUtils::NamedList groups,results;
        if (grouped) { groups.push_back(sampled->output().at(0)); results.push_back(sampled->output().at(0)); }
        results.push_back(test::native_rdd::make<c::Alias>(count->result_attribute(),"n"));
        a::AggUtils::AggregateList ordinary;
        if (mixed) {
            auto rows = (mixed >= 2 ? bind_native_count(metadata->connection(),mixed == 3 ? sampled->output().at(2) : value) :
                bind_native_count_star(metadata->connection()))->to_aggregate_expression();
            ordinary.push_back(rows);
            results.push_back(test::native_rdd::make<c::Alias>(rows->result_attribute(),"rows"));
        }
        a::AggUtils utils(test::native_rdd::make<test::native_rdd::PlannerBackend>(dynamic_cast<Compile &>(*metadata).owner()));
        auto planned = utils.plan_aggregate_with_one_distinct(groups,{count},ordinary,{value},{value},results,sampled).at(0);
        e::exchange::EnsureRequirementsOptions options; options.num_shuffle_partitions = options.default_num_shuffle_partitions = 2;
        auto prepared = test::native_rdd::make<e::exchange::EnsureRequirements>(true,e::PlanningBorrow<const c::Distribution>{},options)->apply(planned);
        prepared->foreach([&](const e::SparkPlan::Ptr &part) { part->bind_rdd_backend(backend); });
        auto final = test::native_rdd::cast<NativeAggregatePlanningRDD>(prepared->execute());
        auto final_shuffle = final ? test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent()) : e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        auto partial = final_shuffle ? test::native_rdd::cast<NativeAggregatePlanningRDD>(final_shuffle->parent()) : e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
        auto global_keys = partial ? test::native_rdd::cast<NativeAggregatePlanningRDD>(partial->parent()) : e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
        auto key_shuffle = global_keys ? test::native_rdd::cast<NativeShuffledPlanningRDD>(global_keys->parent()) : e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        auto local_keys = key_shuffle ? test::native_rdd::cast<NativeAggregatePlanningRDD>(key_shuffle->parent()) : e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
        check(local_keys && final->phase_binding()->distinct_role() == NativeCountDistinctRole::FinalCount &&
            partial->phase_binding()->distinct_role() == NativeCountDistinctRole::PartialCount &&
            global_keys->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            local_keys->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys,
            "Sample DISTINCT lost its actual four-role chain");
        check(local_keys->get_num_partitions() == 3 && key_shuffle->get_num_partitions() == 2 &&
            bool(key_shuffle->hash_binding()) && final->get_num_partitions() == (grouped ? 2 : 1),
            "Sample DISTINCT changed its source/key/final partition domain");
        const size_t key_width = grouped ? 2 : 1, ordinary_width = mixed ? 1 : 0;
        check(local_keys->phase_binding()->states().size() == ordinary_width && global_keys->phase_binding()->states().size() == ordinary_width &&
            local_keys->region()->output().size() == key_width+ordinary_width &&
            key_shuffle->hash_binding()->input_ordinals() == (grouped ? std::vector<uint32_t>{0,1} : std::vector<uint32_t>{0}),
            "LocalKeys lost the complete dedup tuple or ordinary state");
        const auto compiled = compile_native_rdd_region(*local_keys);
        check(compiled.computation->region() && compiled.computation->required_protocol() == 109,
            "Sample LocalKeys lost its complete sampled parent computation");
        size_t samplers = 0;
        for (const auto &node : compiled.computation->region()->nodes) if (is_native_sample(node.fragment)) {
            ++samplers; const auto controls = decode_native_sample(node.fragment).sample;
            check(controls.seed == 123 && controls.partitions == 3 && controls.fraction == fraction,
                "LocalKeys rebound Sample to its dedup reducer domain");
        }
        check(samplers == 1,"LocalKeys duplicated or omitted its sampler");
        const auto &keys_body = compiled.computation->region()->nodes.at(compiled.computation->region()->nodes.size()-1).fragment;
        check(keys_body.partitioning.scope == (mixed ? NativePartitionScope::PartialAggregate : NativePartitionScope::PartialGroups) && keys_body.output_lineage.empty() &&
            keys_body.output_schema == native_rdd_task_output_schema(*local_keys),
            "sampled LocalKeys lost its complete local tuple or claimed a global dedup bucket");
        const auto wire = encode_native_task_fragment(compiled.computation->fragment());
        check(same_native_task_fragment(decode_native_task_fragment(wire),compiled.computation->fragment()),
            "Sample LocalKeys wire changed its sampler/key tuple");
        for (const auto &upper : {global_keys,partial,final})
            check(compile_native_rdd_region(*upper).computation->required_protocol() != 109,
                "DISTINCT reducer recompiled Sample instead of consuming prepared keys/states");
        const auto &producer = *partial->phase_binding(); const auto &consumer = *final->phase_binding();
        check(producer.states().size() == ordinary_width+1 && consumer.states().size() == ordinary_width+1 &&
            producer.buffer_output_ordinals() == consumer.buffer_input_ordinals(),"Sample DISTINCT Final lost its actual COUNT state slots");
        for (size_t i = 0; i < producer.states().size(); ++i)
            check(producer.states().at(i)->equals(*consumer.states().at(i)),"Sample DISTINCT Final changed native COUNT state identity");
        if (mixed) {
            const auto &local = *local_keys->phase_binding(), &global = *global_keys->phase_binding();
            const auto local_request = local.request(), global_request = global.request(), partial_request = producer.request();
            const std::vector<uint32_t> ordinary_slot{uint32_t(key_width)};
            const std::vector<uint32_t> count_slots{uint32_t(grouped ? 1 : 0),uint32_t(grouped ? 2 : 1)};
            check(local_request.aggregate_expressions.size() == 1 && global_request.aggregate_expressions.size() == 1 &&
                partial_request.aggregate_expressions.size() == 2 &&
                local_request.aggregate_expressions.at(0)->mode() == c::AggregateMode::Partial &&
                global_request.aggregate_expressions.at(0)->mode() == c::AggregateMode::PartialMerge &&
                partial_request.aggregate_expressions.at(0)->mode() == c::AggregateMode::PartialMerge &&
                !partial_request.aggregate_expressions.at(0)->is_distinct() &&
                partial_request.aggregate_expressions.at(1)->mode() == c::AggregateMode::Partial &&
                partial_request.aggregate_expressions.at(1)->is_distinct(),
                "Sample mixed COUNT lost ordinary merges or its independent DISTINCT update");
            check(local.buffer_output_ordinals() == ordinary_slot && global.buffer_input_ordinals() == ordinary_slot &&
                global.buffer_output_ordinals() == ordinary_slot && producer.buffer_input_ordinals() == ordinary_slot &&
                producer.buffer_output_ordinals() == count_slots &&
                local.states().at(0)->equals(*global.states().at(0)) && global.states().at(0)->equals(*producer.states().at(0)),
                "Sample mixed COUNT dropped or rebound its ordinary state across dedup");
            if (mixed == 3) {
                const auto other = sampled->output().at(2);
                check(sampled->output().size() == 3 && other->expr_id() != value->expr_id() &&
                    local_request.aggregate_expressions.at(0)->aggregate_function()->children().size() == 1 &&
                    local_request.aggregate_expressions.at(0)->aggregate_function()->children()[0]->fast_equals(*other),
                    "different-column COUNT did not consume its actual sampled u occurrence");
                for (const auto &owner : {local_keys,global_keys})
                    for (const auto &field : owner->region()->output())
                        check(field->expr_id() != other->expr_id(),"raw COUNT(u) argument leaked into the dedup key/state output");
            }
            if (mixed >= 2) {
                check(native_count_role(*local_request.aggregate_expressions.at(0)->aggregate_function()) == NativeCountRole::Arguments &&
                    producer.states().at(0)->equals(*producer.states().at(1)),
                    "mixed COUNT(v) fixture must use argument COUNTs with the same native state definition");
                const auto ordinary_buffer = partial->region()->output().at(count_slots.at(0));
                const auto distinct_buffer = partial->region()->output().at(count_slots.at(1));
                const auto final_request = consumer.request();
                check(ordinary_buffer->expr_id() != distinct_buffer->expr_id() &&
                    final_request.aggregate_expressions.at(0)->aggregate_function()->input_agg_buffer_attributes().at(0)->fast_equals(*ordinary_buffer) &&
                    final_request.aggregate_expressions.at(1)->aggregate_function()->input_agg_buffer_attributes().at(0)->fast_equals(*distinct_buffer),
                    "same-definition COUNT states lost their separate buffer occurrences");
                auto wrong = final_request;
                std::swap(wrong.aggregate_expressions.at(0),wrong.aggregate_expressions.at(1));
                std::swap(wrong.aggregate_attributes.at(0),wrong.aggregate_attributes.at(1));
                const auto actual = test::native_rdd::cast<a::HashAggregateExec>(final->region());
                auto rebound = node(wrong,actual->native_support());
                rejects([&] { test::native_rdd::make<NativeAggregatePhaseBinding>(metadata->connection(),rebound,final->parent(),
                    native_rdd_task_output_schema(*final->parent())); },"DISTINCT Final input does not belong");
            }
        }
        execution::seal_native_rdd_compute(local_keys); check(splits.value() == 1,"Sample LocalKeys sealing resplit the fixed source");
    });
    heap.collect(); heap.close();
}

void exercise(const TableDefinition &fixed,bool grouped) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto context=NativeSparkContext::create_native_safe([] {return util::CallSite{"aggregate RDD fixture","actual AggUtils metadata test"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(context);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);
        auto metadata=services->open_compile_session();
        auto count=bind_native_count(metadata->connection(),scan->output().at(1))->to_aggregate_expression();
        auto sum=bind_native_sum(metadata->connection(),scan->output().at(1))->to_aggregate_expression();
        a::AggUtils::NamedList groups,results;
        if(grouped){groups.push_back(scan->output().at(0));results.push_back(scan->output().at(0));}
        results.push_back(test::native_rdd::make<c::Alias>(count->result_attribute(),"n"));
        results.push_back(test::native_rdd::make<c::Alias>(sum->result_attribute(),"s"));
        a::AggUtils utils(test::native_rdd::make<test::native_rdd::PlannerBackend>(dynamic_cast<Compile &>(*metadata).owner()));
        auto planned=utils.plan_aggregate_without_distinct(groups,{count,sum},results,scan).at(0);
        e::exchange::EnsureRequirementsOptions options;options.num_shuffle_partitions=options.default_num_shuffle_partitions=2;
        auto prepared=test::native_rdd::make<e::exchange::EnsureRequirements>(true,e::PlanningBorrow<const c::Distribution>{},options)->apply(planned);
        prepared->foreach([&](const e::SparkPlan::Ptr &part){part->bind_rdd_backend(backend);});
        auto final=test::native_rdd::cast<NativeAggregatePlanningRDD>(prepared->execute());
        check(bool(final),"HashAggregate do_execute did not produce a real NativeAggregateRDD");
        auto shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
        auto partial=shuffle?test::native_rdd::cast<NativeAggregatePlanningRDD>(shuffle->parent()):e::PlanningBorrow<const NativeAggregatePlanningRDD>{};
        check(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial &&
            final->phase_binding()->phase()==c::AggregateMode::Final,"original AggUtils Partial/Shuffle/Final lineage changed");
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(partial->parent());
        check(source && splits.value()==1,"aggregate metadata must preserve one fixed Scan planning occurrence");
        check(final->get_num_partitions()==(grouped?2:1) && partial->get_num_partitions()==source->get_num_partitions(),
            "aggregate phases changed actual partition domains");
        for(const auto &aggregate:{partial,final}) {
            auto deps=aggregate->dependencies();
            auto one=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->at(0)):nullptr;
            check(one && one->rdd()==aggregate->parent()->core(),"aggregate dependency must retain its actual parent");
            auto parts=aggregate->partitions(),parent_parts=aggregate->parent()->partitions();
            for(size_t i=0;i<parts->size();++i)
                check(parts->at(i)==parent_parts->at(i) && one->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                    "aggregate narrow partition identity changed");
        }
        check(bool(shuffle->hash_binding())==grouped && (grouped || shuffle->get_num_partitions()==1),
            "original grouped Hash/global Single requirement was not retained");
        const auto &pb=*partial->phase_binding(),&fb=*final->phase_binding();
        check(pb.states().size()==2 && fb.states().size()==2 && pb.states().at(0)->equals(*fb.states().at(0)) &&
            pb.buffer_output_ordinals()==fb.buffer_input_ordinals(),"state producer and consumer occurrence proofs differ");
        const auto schema=native_rdd_task_output_schema(*partial);
        for(size_t i=0;i<pb.states().size();++i) {
            const auto slot=pb.buffer_output_ordinals().at(i);
            check(decode_duckdb_type(schema.at(slot).type).EqualsIncludingCollation(pb.states().at(i)->carrier_type()),
                "Partial sealed schema must expose native storage carrier rather than erase state identity");
        }
        auto partial_code=compile_native_rdd_region(*partial),final_code=compile_native_rdd_region(*final);
        check(partial_code.computation && final_code.computation && splits.value()==1,"aggregate native codec compilation must not resplit or execute Scan");
        check(partial_code.computation->fragment().partitioning.scope==NativePartitionScope::PartialAggregate &&
            partial_code.computation->fragment().output_lineage.empty(),
            "unpartitioned local Partial must not claim an inherited Hash bucket layout");
        auto actual_physical=test::native_rdd::cast<a::HashAggregateExec>(final->region());
        auto bad=request(*actual_physical);bad.initial_input_buffer_offset+=1;
        rejects([&]{backend->hash_aggregate(node(bad,actual_physical->native_support()),shuffle);},"buffer");
        bad=request(*test::native_rdd::cast<a::HashAggregateExec>(partial->region()));
        bad.aggregate_expressions.at(0)=test::native_rdd::make<c::AggregateExpression>(bad.aggregate_expressions.at(0)->aggregate_function(),c::AggregateMode::PartialMerge,false);
        rejects([&]{backend->hash_aggregate(node(bad,test::native_rdd::cast<a::HashAggregateExec>(partial->region())->native_support()),source);}, grouped ? "DISTINCT global keys require their actual local key producer" :
            "native state PartialMerge requires its actual complete key producer");
        bad=request(*actual_physical);
        auto star=bind_native_count_star(metadata->connection());
        bad.aggregate_expressions.at(0)=test::native_rdd::make<c::AggregateExpression>(star,c::AggregateMode::Final,false);
        auto wrong_state_support=qualify_native_hash_aggregate(metadata->connection(),bad);
        rejects([&]{backend->hash_aggregate(node(bad,wrong_state_support),shuffle);},"buffer");
        bad=request(*actual_physical);bad.is_streaming=true;
        rejects([&]{backend->hash_aggregate(node(bad,actual_physical->native_support()),shuffle);},"native aggregate RDD requires batch input");
        auto foreign_services=Services::create(context);auto foreign=test::native_rdd::backend(foreign_services);
        rejects([&]{foreign->hash_aggregate(actual_physical,shuffle);},"same-query");
        auto partial_node=test::native_rdd::cast<a::HashAggregateExec>(partial->region());
        bad=request(*partial_node);bad.aggregate_expressions.at(0)=test::native_rdd::make<c::AggregateExpression>(bad.aggregate_expressions.at(0)->aggregate_function(),c::AggregateMode::Partial,true);
        rejects([&]{backend->hash_aggregate(node(bad,partial_node->native_support()),source);},"DISTINCT COUNT lost its complete deduplicated key input");
        bad=request(*partial_node);
        bad.aggregate_expressions.at(0)=test::native_rdd::make<c::AggregateExpression>(bad.aggregate_expressions.at(0)->aggregate_function(),c::AggregateMode::Complete,false);
        rejects([&]{backend->hash_aggregate(node(bad,partial_node->native_support()),source);},"native aggregate RDD requires certified phase functions");
        bad=request(*partial_node);bad.aggregate_expressions.clear();bad.aggregate_attributes.clear();
        auto no_functions=qualify_native_hash_aggregate(metadata->connection(),bad);
        rejects([&]{backend->hash_aggregate(node(bad,no_functions),source);},"native grouping Partial must preserve its complete key tuple");
        if(grouped) {
            bad=request(*partial_node);
            const auto key=test::native_rdd::cast<c::AttributeReference>(bad.grouping_expressions.at(0));
            bad.grouping_expressions.at(0)=test::native_rdd::make<c::AttributeReference>(key->name(),key->data_type(),key->nullable());
            rejects([&]{backend->hash_aggregate(node(bad,partial_node->native_support()),source);},"actual input occurrence");
            if(key->nullable()) {
                bad=request(*partial_node);bad.grouping_expressions.at(0)=test::native_rdd::cast<c::NamedExpression>(key->with_nullability(false));
                rejects([&]{backend->hash_aggregate(node(bad,partial_node->native_support()),source);},"actual input occurrence");
            }
        }
        auto changed_input=final->parent()->region()->output();
        changed_input.at(0)=changed_input.at(0)->with_nullability(!changed_input.at(0)->nullable());
        rejects([&]{fb.validate(*actual_physical,changed_input,native_rdd_task_output_schema(*shuffle));},"frozen actual request/input");
        bad=request(*partial_node);
        auto ordered=bind_native_first(metadata->connection(),scan->output().at(1),false);
        check(ordered->order_dependent() && native_source_combinable_aggregate(metadata->connection(), *ordered),
            "First fixture must have certified merging despite its order dependence");
        bad.aggregate_expressions.at(0)=test::native_rdd::make<c::AggregateExpression>(ordered,c::AggregateMode::Partial,false);
        auto ordered_support=qualify_native_hash_aggregate(metadata->connection(),bad);
        rejects([&]{backend->hash_aggregate(node(bad,ordered_support),source);},"native Partial output does not preserve its exact input buffer occurrence");
        // Explicit selected aggregate cutoffs must name a real parent or actual
        // P/F-over-aggregate occurrence; an arbitrary computed node is not reusable.
        auto selected=compile_native_rdd_region(NativeRDDRegionSelection{partial,{{partial->region()->children()[0],source,{}}}});
        check(bool(selected.computation),"actual immediate aggregate input cutoff was not compilable");
        const auto source_output=native_rdd_task_output_schema(*source);
        NativeRDDRegionSelection computed_source{partial,{{partial->region()->children()[0],source,source_output,
            NativeRDDRegionInputRole::SourceComputationOutput}}};
        const auto computed=compile_native_rdd_region(computed_source);
        check(computed.computation && computed.computation->fragment().sources.at(0).schema==source_output,
            "actual Source computation output lost its sealed positional layout");
        auto wrong_source=computed_source;wrong_source.inputs.at(0).storage_schema->at(0).name="wrong_source_slot";
        rejects([&]{compile_native_rdd_region(wrong_source);},"complete positional schema");
        auto physical_source=computed_source;physical_source.inputs.at(0).role=NativeRDDRegionInputRole::Boundary;
        rejects([&]{compile_native_rdd_region(physical_source);},"fixed schema");
        auto self_source=computed_source;self_source.root=source;self_source.inputs.at(0).boundary=source->region();
        rejects([&]{compile_native_rdd_region(self_source);},"selected immediate Sort/Aggregate/Limit parent");
        e::ProjectExec::NamedList visible;
        for(const auto &output:partial->region()->output()) visible.push_back(output);
        auto projection=test::native_rdd::make<e::ProjectExec>(visible,partial->region());
        auto projected=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(projection,partial));
        const auto cutoff=projected->region()->children()[0];
        auto cutoff_code=compile_native_rdd_region(NativeRDDRegionSelection{projected,{{cutoff,partial,schema}}});
        check(bool(cutoff_code.computation),"real Project-over-Aggregate cutoff lost complete native state layout");
        auto substitute=test::native_rdd::cast<NativeAggregatePlanningRDD>(backend->hash_aggregate(partial_node,source));
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{projected,{{cutoff,substitute,schema}}});},"actual owner/physical child occurrence");

    });
    heap.collect();heap.close();
}
}

static void run_contract(int scenario) {
    auto root=util::ThreadContext::bind_root();
    Directory fixture;const auto &directory=fixture.path;
    DuckDBExecutor writer((directory/"writer").string());
    const auto first=directory/"a.parquet",second=directory/"b.parquet";
    if(scenario==4) {
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT,1::BIGINT),(1,10,NULL),(1,10,2),"
            "(1,NULL,3),(2,20,NULL),(3,NULL,4),(4,30,NULL))t(key,value,other_value)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT,NULL::BIGINT),(1,10,5),"
            "(1,NULL,NULL),(2,20,6),(3,NULL,7),(4,30,NULL))t(key,value,other_value)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    } else {
        writer.query("COPY (SELECT i%3::BIGINT k,CASE WHEN i%4=0 THEN NULL ELSE i END::BIGINT v FROM range(8)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT NULL::BIGINT k,NULL::BIGINT v) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    }
    const auto fixed=discover_parquet_table({first,second});
    const auto sampled_fixed=discover_parquet_table({first,second,first});
    if(scenario==0) {
        for(bool grouped:{false,true}) {
            SCOPED_TRACE(grouped);exercise(fixed,grouped);
        }
    } else if(scenario==1) {
        for(bool grouped:{false,true})for(double fraction:{0.0,0.5,1.0}) {
            SCOPED_TRACE("grouped="+std::to_string(grouped)+" fraction="+std::to_string(fraction));
            sample_aggregate_metadata(sampled_fixed,grouped,fraction);
        }
    } else if(scenario==2) {
        for(double fraction:{0.0,0.5,1.0}) {
            SCOPED_TRACE(fraction);sample_aggregate_metadata(sampled_fixed,false,fraction,true);
        }
    } else if(scenario==3 || scenario==4) {
        for(unsigned mixed:{0U,1U,2U,3U}) {
            if((mixed==3)!=(scenario==4))continue;
            for(bool grouped:{false,true})for(double fraction:{0.0,0.5,1.0}) {
                SCOPED_TRACE("mixed="+std::to_string(mixed)+" grouped="+std::to_string(grouped)+" fraction="+std::to_string(fraction));
                sample_distinct_metadata(sampled_fixed,grouped,fraction,mixed);
            }
        }
    } else throw std::invalid_argument("unknown aggregate metadata scenario");
}

TEST(NativeAggregateRdd, PartialAggregateBindingsAndSampledMetadata) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(NativeAggregateRdd, SampledPartialAndFinalMetadata) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(NativeAggregateRdd, ZeroColumnSampledCountMetadata) {
    EXPECT_NO_THROW(run_contract(2));
}

TEST(NativeAggregateRdd, SampledDistinctCountMetadata) {
    EXPECT_NO_THROW(run_contract(3));
}

TEST(NativeAggregateRdd, SampledDistinctDifferentColumnCountMetadata) {
    EXPECT_NO_THROW(run_contract(4));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
