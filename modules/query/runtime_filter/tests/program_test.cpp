#include "gtest_runner.hpp"
#include "lemo/runtime_filter/program.hpp"
#include "lemo/plan/broadcast_coverage.hpp"
#include <iostream>

using namespace lemo;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}

static int run_contract() {
    try {
        check(!runtime_filter::make_preparation({}),"empty plugin installed a factory");
        const auto factory=runtime_filter::make_preparation({{1,0,0,2,9,1}},std::chrono::milliseconds(0));
        auto plugin=factory();
        bool ready=false;
        uint32_t attempt=0;
        const SelectedDomainReader read=[&](uint32_t stage,uint32_t port)->std::optional<ScanKeyDomain> {
            check(stage==1 && port==0,"plugin requested an unrelated domain");
            if(!ready)return {};
            ScanKeyDomain value;value.schema={{1,"k",{},true}};
            value.blocks.push_back({{"plugin-query",stage,0,attempt},"incarnation",port,0,{},std::string(64,'0'),true});return value;
        };
        check(!plugin->before_stage(3,read),"unrelated stage was delayed");
        const auto deadline=plugin->before_stage(2,read);
        check(bool(deadline),"missing optional domain did not return a bounded hint");
        check(plugin->before_stage(2,read)==deadline,"plugin moved its deadline");
        check(plugin->scan_inputs(2,read).empty(),"missing output was used as an empty key set");
        ready=true;
        check(!plugin->before_stage(2,read),"complete selected domain remained delayed");
        const auto bound=plugin->scan_inputs(2,read);
        check(bound.size()==1 && bound[0].target_port==9 && bound[0].target_column==1 && bound[0].key_column==0,
            "plugin changed key/target mapping");
        ready=false;
        check(plugin->scan_inputs(2,read).empty(),"invalidated output survived in plugin cache");
        const SelectedDomainReader oversized=[](uint32_t,uint32_t)->std::optional<ScanKeyDomain> {
            ScanKeyDomain value;value.schema={{1,std::string(1024*1024,'x'),{},true}};return value;
        };
        check(plugin->scan_inputs(2,oversized).empty(),"optional metadata overflow did not fall back");
        auto second=factory();
        check(second->scan_inputs(3,read).empty(),"plugin state leaked to unrelated query/stage");
        runtime_filter::Binding partition{1,0,0,2,9,1,PartitionFileSelector{1,[](const auto &) {
            return std::set<std::string>{};
        }}};
        partition.exchange=7;
        const auto partition_plugin=runtime_filter::make_preparation({partition})();
        ready=true;
        const auto partition_inputs=partition_plugin->partition_inputs(2,read);
        check(partition_inputs.size()==1 && partition_inputs[0].exchange==7 && partition_inputs[0].domain,
            "partition selector lost its business broadcast identity");
        ready=false;
        const auto invalidated_partition=partition_plugin->partition_inputs(2,read);
        check(invalidated_partition.size()==1 && !invalidated_partition[0].domain,
            "invalidated broadcast retained a partition key domain");
        ++attempt;
        ready=true;
        const auto replacement=partition_plugin->partition_inputs(2,read);
        check(replacement.size()==1 && replacement[0].domain &&
            replacement[0].domain->blocks.front().empty &&
            replacement[0].domain->blocks.front().producer.attempt_id==attempt,
            "a selected empty retry is a fresh complete key domain");

        PlanStage build;build.id=1;build.tasks.resize(2);build.tasks[0].id=0;build.tasks[1].id=1;
        PlanTask target;target.inputs={{"",ProducerPartition{1,0,0,0}}, {"",ProducerPartition{1,1,0,0}}};
        target.input_ports={{9,{0,1},PartitionReadKind::Broadcast,7}};
        check(consumes_complete_broadcast(target,build,0,7),"complete business broadcast was rejected");
        check(!consumes_complete_broadcast(target,build,0,8),"different exchange reused file pruning");
        target.input_ports[0].inputs.pop_back();
        check(!consumes_complete_broadcast(target,build,0,7),"partial build domain reused file pruning");
        target.input_ports[0].inputs.push_back(1);
        target.inputs[1].producer->stage_id=3;
        check(!consumes_complete_broadcast(target,build,0,7),"different producer reused file pruning");
        std::cout<<"PASS runtime filter optional preparation contracts\n";
        return 0;
    } catch(const std::exception &error) {ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(RuntimeFilterContract, RuntimeFilterPayloadAndSourceBinding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}


namespace {
using namespace std::chrono_literals;
using runtime_filter::Binding;

ScanKeyDomain filter_domain(size_t name_bytes = 1) {
    ScanKeyDomain domain;
    domain.schema = {{1, std::string(name_bytes, 'k'), {}, true}};
    return domain;
}

TEST(RuntimeFilterPreparationContracts, FactoryBudgetsAcceptEndpointsAndRejectExcess) {
    const Binding binding{1, 0, 0, 2, 9, 1};
    EXPECT_FALSE(runtime_filter::make_preparation({}));
    for (auto wait : {0ms, 1000ms}) {
        const auto factory = runtime_filter::make_preparation(std::vector<Binding>(16, binding), wait);
        ASSERT_TRUE(bool(factory));
        ASSERT_NE(factory(), nullptr);
    }
    EXPECT_THROW(runtime_filter::make_preparation(std::vector<Binding>(17, binding)), std::invalid_argument);
    EXPECT_THROW(runtime_filter::make_preparation({binding}, -1ms), std::invalid_argument);
    EXPECT_THROW(runtime_filter::make_preparation({binding}, 1001ms), std::invalid_argument);
    EXPECT_TRUE(bool(runtime_filter::make_preparation({binding}, 1ms)));
}

TEST(RuntimeFilterPreparationContracts, MissingDomainsKeepDeadlinePerStageAndFactoryInstance) {
    const auto factory = runtime_filter::make_preparation({{1, 0, 0, 2, 9, 1}}, 1000ms);
    auto preparation = factory();
    bool ready = false;
    unsigned reads = 0;
    const SelectedDomainReader reader = [&](uint32_t stage, uint32_t port) -> std::optional<ScanKeyDomain> {
        EXPECT_EQ(stage, 1u); EXPECT_EQ(port, 0u); ++reads;
        if (!ready) return {};
        return filter_domain();
    };
    EXPECT_FALSE(preparation->before_stage(99, reader).has_value());
    EXPECT_EQ(reads, 0u);
    const auto deadline = preparation->before_stage(2, reader);
    ASSERT_TRUE(deadline.has_value());
    EXPECT_EQ(preparation->before_stage(2, reader), deadline);
    ready = true;
    EXPECT_FALSE(preparation->before_stage(2, reader).has_value());
    ready = false;
    EXPECT_EQ(preparation->before_stage(2, reader), deadline);
    auto other = factory();
    ready = true;
    EXPECT_FALSE(other->before_stage(2, reader).has_value());
    EXPECT_TRUE(other->scan_inputs(2, reader).size() == 1);
}

TEST(RuntimeFilterPreparationContracts, InvalidKeyAndUnrelatedStageDoNotSuppressValidBinding) {
    auto preparation = runtime_filter::make_preparation({{1, 0, 1, 2, 9, 1}, {3, 4, 0, 2, 7, 8}})();
    std::vector<std::pair<uint32_t, uint32_t>> requested;
    const SelectedDomainReader reader = [&](uint32_t stage, uint32_t port) -> std::optional<ScanKeyDomain> {
        requested.emplace_back(stage, port); return filter_domain();
    };
    EXPECT_TRUE(preparation->scan_inputs(99, reader).empty());
    EXPECT_TRUE(requested.empty());
    const auto values = preparation->scan_inputs(2, reader);
    EXPECT_EQ(requested, (std::vector<std::pair<uint32_t, uint32_t>>{{1, 0}, {3, 4}}));
    ASSERT_EQ(values.size(), 1u);
    EXPECT_EQ(values[0].key_column, 0u);
    EXPECT_EQ(values[0].target_port, 7u);
    EXPECT_EQ(values[0].target_column, 8u);
}

TEST(RuntimeFilterPreparationContracts, CombinedEnvelopeBudgetSkipsOverflowAndStillAdmitsLaterSmallDomain) {
    auto preparation = runtime_filter::make_preparation({
        {1, 0, 0, 2, 9, 1}, {3, 0, 0, 2, 10, 1},
        {4, 0, 0, 2, 11, 1}, {5, 0, 0, 2, 12, 1}})();
    const SelectedDomainReader reader = [](uint32_t stage, uint32_t) -> std::optional<ScanKeyDomain> {
        // Three ~400 KiB envelopes exceed the shared 1 MiB budget; the small
        // final domain still fits after the third is skipped.
        return filter_domain(stage == 5 ? 1 : 200000);
    };
    const auto values = preparation->scan_inputs(2, reader);
    ASSERT_EQ(values.size(), 3u);
    EXPECT_EQ(values[0].target_port, 9u);
    EXPECT_EQ(values[1].target_port, 10u);
    EXPECT_EQ(values[2].target_port, 12u);
    EXPECT_EQ(preparation->scan_inputs(2, reader).size(), 3u); // Per-call budget.
}

TEST(RuntimeFilterPreparationContracts, PartitionBindingDoesNotDelayOrBecomeRowFilterAndRetainsFallback) {
    unsigned selector_calls = 0;
    Binding partition{1, 3, 1, 2, 9, 4, PartitionFileSelector{1, [&](const auto &) {
        ++selector_calls; return std::set<std::string>{"selected.parquet"};
    }}};
    partition.exchange = 7;
    auto preparation = runtime_filter::make_preparation({partition})();
    unsigned reads = 0;
    const SelectedDomainReader reader = [&](uint32_t stage, uint32_t port) -> std::optional<ScanKeyDomain> {
        ++reads; EXPECT_EQ(stage, 1u); EXPECT_EQ(port, 3u);
        return filter_domain(); // key_column 1 is outside a single-column schema.
    };
    EXPECT_FALSE(preparation->before_stage(2, reader).has_value());
    EXPECT_TRUE(preparation->scan_inputs(2, reader).empty());
    EXPECT_EQ(reads, 0u);
    const auto values = preparation->partition_inputs(2, reader);
    ASSERT_EQ(values.size(), 1u);
    EXPECT_EQ(values[0].exchange, 7u);
    EXPECT_FALSE(values[0].domain.has_value());
    EXPECT_EQ(selector_calls, 0u); // Metadata preparation never invokes FileIO selection.
    EXPECT_TRUE(preparation->partition_inputs(99, reader).empty());
    EXPECT_EQ(reads, 1u);
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
