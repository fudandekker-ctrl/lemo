#include "gtest_runner.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/transport/endpoint.hpp"
#include <cstdlib>
#include <exception>
#include <fstream>
#include <unistd.h>

namespace {
struct SelectorDirectory {
    std::filesystem::path path;
    SelectorDirectory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-selector-contract-XXXXXX").string();
        const auto created=mkdtemp(pattern.data());
        if (!created) throw std::runtime_error("selector fixture directory");
        path=created;
    }
    ~SelectorDirectory() { std::error_code error; std::filesystem::remove_all(path,error); }
};
}

TEST(MetadataRewriteContract, PreviewOwnsExactSnapshotPartitionAndSelectedFileOrder) {
    lemo::MetadataRewritePreview preview;
    preview.base.table_id="orders-id"; preview.base.revision=7; preview.base.snapshot=11;
    preview.base.metadata="/metadata/v7.json";
    preview.base.schema={{3,"key",{lemo::LogicalTypeId::BigInt},false},
        {8,"payload",{lemo::LogicalTypeId::Varchar},true}};
    const lemo::LogicalSchema expected{{3, "key", {lemo::LogicalTypeId::BigInt}, false},
                                {8, "payload", {lemo::LogicalTypeId::Varchar}, true}};
    preview.base.files={"/data/unselected.parquet"};
    preview.files={{"/data/b.parquet",20,2},{"/data/a.parquet",10,1}};
    for (auto partition : std::vector<std::optional<int64_t>>{{},-3}) {
        preview.partition=partition;
        auto statement=lemo::make_metadata_rewrite_statement("orders",preview);
        ASSERT_TRUE(statement.insert_target);
        const auto &target=*statement.insert_target;
        EXPECT_EQ(target.source_name,"orders"); EXPECT_EQ(target.source_schema,expected);
        ASSERT_TRUE(target.snapshot);
        EXPECT_EQ(target.snapshot->table_id,preview.base.table_id);
        EXPECT_EQ(target.snapshot->catalog_revision,7); EXPECT_EQ(target.snapshot->snapshot_id,11);
        EXPECT_EQ(target.snapshot->metadata_uri,"/metadata/v7.json");
        EXPECT_EQ(statement.rewrite_partition,partition);
        EXPECT_EQ(statement.rewrite_files,(std::vector<std::string>{"/data/b.parquet","/data/a.parquet"}));
        EXPECT_EQ(lemo::statement_query_schema(statement.query),expected);
        const auto wire=lemo::encode_statement(statement);
        EXPECT_EQ(lemo::encode_statement(lemo::decode_statement(wire)),wire);
        EXPECT_TRUE(statement.overwrite_partitions.empty()); EXPECT_FALSE(statement.cow_delete);
        EXPECT_FALSE(statement.cow_update); EXPECT_FALSE(statement.overwrite_scope);
        auto saved=preview;
        preview.base.schema.clear(); preview.files.clear(); preview.base.table_id="changed";
        EXPECT_EQ(statement.insert_target->source_schema,expected);
        EXPECT_EQ(statement.insert_target->snapshot->table_id,saved.base.table_id);
        EXPECT_EQ(statement.rewrite_files,(std::vector<std::string>{"/data/b.parquet","/data/a.parquet"}));
        preview=std::move(saved);
    }
}
TEST(MetadataRewriteContract, EmptyQueueAlternatesDiscoveryAndCompletedSweepBacksOff) {
    for (bool completed : {false,true}) {
        SelectorDirectory directory;
        unsigned discoveries=0, queued=0;
        lemo::MetadataRewriteSelector selector({},
            [&](lemo::MetadataClient &) -> std::optional<lemo::MetadataRewriteSelector::Targets> {
                ++discoveries;
                if (completed) return std::nullopt;
                return lemo::MetadataRewriteSelector::Targets{};
            },
            [&](lemo::MetadataClient &) -> std::optional<std::pair<std::string,lemo::MetadataDataRewriteCheck>> {
                ++queued; return std::nullopt;
            },lemo::Endpoint{"127.0.0.1",1},directory.path);
        for (unsigned turn=0;turn<6;++turn) {
            EXPECT_FALSE(selector.select());
            EXPECT_EQ(queued,turn+1);
            EXPECT_EQ(discoveries,completed ? unsigned(turn>0) : (turn+1)/2);
        }
    }
}

TEST(MetadataRewriteContract, UnsupportedQueueRetainsPollingAndRealFailurePreservesException) {
    SelectorDirectory directory;
    unsigned discoveries=0, queued=0;
    const auto failure=std::make_exception_ptr(lemo::MetadataError(lemo::MetadataErrorCode::PermissionDenied,"queue denied"));
    bool deny=true;
    lemo::MetadataRewriteSelector selector({},
        [&](lemo::MetadataClient &) -> std::optional<lemo::MetadataRewriteSelector::Targets> {
            ++discoveries; return std::nullopt;
        },
        [&](lemo::MetadataClient &) -> std::optional<std::pair<std::string,lemo::MetadataDataRewriteCheck>> {
            ++queued;
            if (deny) std::rethrow_exception(failure);
            throw lemo::MetadataError(lemo::MetadataErrorCode::Unsupported,"old metadata queue");
        },lemo::Endpoint{"127.0.0.1",1},directory.path);
    std::exception_ptr observed;
    try { selector.select(); } catch (...) { observed=std::current_exception(); }
    EXPECT_EQ(observed,failure); EXPECT_EQ(queued,1u); EXPECT_EQ(discoveries,0u);
    deny=false;
    for (unsigned turn=0;turn<4;++turn) EXPECT_FALSE(selector.select());
    EXPECT_EQ(queued,5u); EXPECT_EQ(discoveries,2u);
}

TEST(MetadataRewriteContract, SelectorOwnershipIsExclusiveReacquirableAndDoesNotFollowSymlink) {
    SelectorDirectory directory;
    const lemo::MetadataRewriteSelector::Discover discover=[](lemo::MetadataClient &) {
        return std::optional<lemo::MetadataRewriteSelector::Targets>{};
    };
    const lemo::MetadataRewriteSelector::NextCheck queued=[](lemo::MetadataClient &) {
        return std::optional<std::pair<std::string,lemo::MetadataDataRewriteCheck>>{};
    };
    const lemo::Endpoint endpoint{"127.0.0.1",1};
    {
        lemo::MetadataRewriteSelector first({},discover,queued,endpoint,directory.path);
        EXPECT_THROW((lemo::MetadataRewriteSelector({},discover,queued,endpoint,directory.path)),std::runtime_error);
    }
    EXPECT_NO_THROW((lemo::MetadataRewriteSelector({},discover,queued,endpoint,directory.path)));
    const auto target=directory.path/"retained-target";
    { std::ofstream output(target); output << "retained"; ASSERT_TRUE(output.good()); }
    std::filesystem::remove(directory.path/"auto-rewrite-selector.lock");
    std::filesystem::create_symlink(target,directory.path/"auto-rewrite-selector.lock");
    EXPECT_THROW((lemo::MetadataRewriteSelector({},discover,queued,endpoint,directory.path)),std::runtime_error);
    std::ifstream input(target); std::string value; input >> value;
    EXPECT_EQ(value,"retained");
}

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
