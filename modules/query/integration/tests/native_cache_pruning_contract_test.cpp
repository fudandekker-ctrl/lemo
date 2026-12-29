#include "gtest_runner.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/rdd/thread_context.hpp"
#include <limits>
#include <stdexcept>
#include <vector>

namespace {
namespace c=lemo::catalyst;
namespace e=lemo::execution;
namespace cache=e::columnar;
using lemo::test::native_query::make;
using Kind=cache::CacheBatchFilter::Kind;
struct FilterTreeCaptured final : std::logic_error { FilterTreeCaptured():std::logic_error("filter tree observed; no evaluation") {} };
class FilterProbe final : public cache::CacheRuntime {
    using Filters=std::vector<cppgc::Member<const cache::CacheBatchFilter>>;
    struct GCArgs {}; friend struct c::NodeFactory<FilterProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    FilterProbe(e::PlanningOwnerAccess &access,GCArgs &&) noexcept:CacheRuntime(access),fields_(std::tuple<Filters>{}) {}
    using R=e::PlanningRDD::Ptr; using S=lemo::storage::StorageLevel::Ptr; using Conf=lemo::sql::internal::SQLConf;
    R encode(R,const Attributes &,S,const Conf &,bool) const override { throw std::logic_error("unexpected encode"); }
    R decode(R,const Attributes &,const Attributes &,const Conf &,bool,e::SparkPlan::Ptr) const override { throw std::logic_error("unexpected decode"); }
    R persist(R,S,const std::string &,const cache::CacheStatisticsCounters &) const override { throw std::logic_error("unexpected persist"); }
    void unpersist(R,bool) const override { throw std::logic_error("unexpected unpersist"); }
    R with_scan_metrics(R,const cache::CacheScanCounters &,bool) const override {
        throw std::logic_error("unexpected scan metrics");
    }
    R filter(R input,const std::vector<cache::CacheBatchFilter::Ptr> &filters,const Attributes &) const override {
        EXPECT_TRUE(input && input->core());
        auto access=c::CurrentAccess::get(); fields_.get<0>().clear();
        for (auto filter : filters) fields_.get<0>().push_back(access.member(filter));
        // This probe observes only the compiler/runtime handoff. It never
        // returns an identity RDD or pretends to evaluate cache statistics.
        throw FilterTreeCaptured();
    }
    std::vector<cache::CacheBatchFilter::Ptr> filters() const {
        auto access=c::CurrentAccess::get();
        return c::FieldRead<Filters>::read(access,fields_.get<0>());
    }
    void Trace(cppgc::Visitor *visitor) const override { CacheRuntime::Trace(visitor); fields_.Trace(visitor); }
private:
    mutable c::PlanningFields<Filters> fields_;
};
template<class Inspect> void with_pruning(Inspect inspect) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread=lemo::util::ThreadContext::bind_root();
        auto context=lemo::NativeSparkContext::create_native_safe(
            +[]() -> lemo::util::CallSite { return {"cache pruning UT","metadata handoff only"}; });
        auto native=lemo::NativePlanningRuntime::create_native_safe();
        auto services=lemo::test::native_query::PlanningServices::create(native,context);
        auto attachment=lemo::NativePlanningServicesAttachment::from(c::qualify_native(services));
        auto logical=make<c::Range>(0,9,1,std::optional<int32_t>{2});
        auto leaf=make<e::RangeExec>(logical,2);
        auto input=make<lemo::NativeRangePlanningRDD>(leaf,attachment);
        auto probe=make<FilterProbe>();
        auto serializer=make<cache::DefaultCachedBatchSerializer>(probe);
        duckdb::Connection connection(native->database());
        inspect(serializer,probe,input,leaf->output(),connection);
        EXPECT_EQ(services->compilations,0);
    });
    heap.collect(); heap.close();
}

TEST(NativeCachePruningContract, FilterNodeShapeRequiresCompleteOperands) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        auto truth=make<cache::CacheBatchFilter>(Kind::True);
        auto literal=make<c::Literal>(duckdb::Value::BIGINT(7));
        EXPECT_EQ(make<cache::CacheBatchFilter>(Kind::HasNull,0)->column_ordinal(),0);
        EXPECT_EQ(make<cache::CacheBatchFilter>(Kind::Contains,0,literal)->literal(),literal);
        EXPECT_EQ(make<cache::CacheBatchFilter>(Kind::And,-1,e::PlanningBorrow<const c::Literal>{},
            std::vector<cache::CacheBatchFilter::Ptr>{truth,truth})->children().size(),2u);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::Contains,-1,literal),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::HasNonNull,-1),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::Contains,0),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::And),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::Or,-1,e::PlanningBorrow<const c::Literal>{},
            std::vector<cache::CacheBatchFilter::Ptr>{truth}),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::True,-1,e::PlanningBorrow<const c::Literal>{},
            std::vector<cache::CacheBatchFilter::Ptr>{truth}),std::invalid_argument);
        EXPECT_THROW(make<cache::CacheBatchFilter>(Kind::And,-1,e::PlanningBorrow<const c::Literal>{},
            std::vector<cache::CacheBatchFilter::Ptr>{truth,{}}),std::invalid_argument);
    });
}

TEST(NativeCachePruningContract, BoundComparisonsPreserveInclusiveDirectionAndLiteral) {
    with_pruning([](auto serializer,auto probe,auto input,const auto &attributes,auto &connection) {
        auto key=attributes.front(); auto literal=make<c::Literal>(duckdb::Value::BIGINT(7));
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
        using Comparison=lemo::execution::PlanningBorrow<const c::BinaryComparison>;
        const std::vector<std::pair<Comparison,Kind>> cases{
            {make<c::EqualTo>(key,literal),Kind::Contains},{make<c::EqualNullSafe>(literal,key),Kind::Contains},
            {make<c::LessThan>(key,literal),Kind::LowerLT},{make<c::LessThan>(literal,key),Kind::LiteralLTUpper},
            {make<c::LessThanOrEqual>(key,literal),Kind::LowerLE},{make<c::LessThanOrEqual>(literal,key),Kind::LiteralLEUpper},
            {make<c::GreaterThan>(key,literal),Kind::LiteralLTUpper},{make<c::GreaterThan>(literal,key),Kind::LowerLT},
            {make<c::GreaterThanOrEqual>(key,literal),Kind::LiteralLEUpper},{make<c::GreaterThanOrEqual>(literal,key),Kind::LowerLE}};
        for (const auto &item : cases) {
            auto bound=compiler.bind_comparison(item.first);
            EXPECT_THROW(serializer->build_filter(input,{bound},attributes),FilterTreeCaptured);
            const auto filters=probe->filters(); ASSERT_EQ(filters.size(),1u);
            EXPECT_EQ(filters.front()->kind(),item.second); EXPECT_EQ(filters.front()->column_ordinal(),0);
            ASSERT_TRUE(filters.front()->literal());
            EXPECT_EQ(filters.front()->literal()->value(),literal->value());
        }
        EXPECT_THROW(serializer->build_filter(input,{make<c::IsNull>(key->with_name("renamed"))},attributes),FilterTreeCaptured);
        ASSERT_EQ(probe->filters().size(),1u); EXPECT_EQ(probe->filters().front()->kind(),Kind::HasNull);
        EXPECT_EQ(probe->filters().front()->column_ordinal(),0);
    });
}

TEST(NativeCachePruningContract, BooleanAndInFallbacksNeverStrengthenUnknownPredicates) {
    with_pruning([](auto serializer,auto probe,auto input,const auto &attributes,auto &connection) {
        auto key=attributes.front(); auto known=make<c::IsNull>(key);
        auto unknown=c::Literal::true_literal();
        EXPECT_THROW(serializer->build_filter(input,{make<c::And>(known,unknown)},attributes),FilterTreeCaptured);
        ASSERT_EQ(probe->filters().size(),1u); EXPECT_EQ(probe->filters().front()->kind(),Kind::HasNull);
        EXPECT_THROW(serializer->build_filter(input,{make<c::Or>(known,unknown)},attributes),FilterTreeCaptured);
        EXPECT_TRUE(probe->filters().empty());
        EXPECT_THROW(serializer->build_filter(input,{make<c::Not>(known)},attributes),FilterTreeCaptured);
        EXPECT_TRUE(probe->filters().empty());
        auto absent=make<c::AttributeReference>("absent",duckdb::LogicalType::BIGINT);
        EXPECT_THROW(serializer->build_filter(input,{make<c::IsNull>(absent)},attributes),FilterTreeCaptured);
        EXPECT_TRUE(probe->filters().empty());
        EXPECT_THROW(serializer->build_filter(input,{},attributes),FilterTreeCaptured);
        EXPECT_TRUE(probe->filters().empty());
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
        auto seven=make<c::Literal>(duckdb::Value::BIGINT(7)), eight=make<c::Literal>(duckdb::Value::BIGINT(8));
        auto in=compiler.bind_in(make<c::In>(key,c::Expression::Children{seven,eight}));
        EXPECT_THROW(serializer->build_filter(input,{in},attributes),FilterTreeCaptured);
        const auto filters=probe->filters(); ASSERT_EQ(filters.size(),1u); EXPECT_EQ(filters.front()->kind(),Kind::Or);
        const auto children=filters.front()->children(); ASSERT_EQ(children.size(),2u);
        EXPECT_EQ(children[0]->kind(),Kind::Contains); EXPECT_EQ(children[1]->kind(),Kind::Contains);
        EXPECT_EQ(children[0]->literal()->value(),seven->value()); EXPECT_EQ(children[1]->literal()->value(),eight->value());
        auto dynamic=compiler.bind_in(make<c::In>(key,c::Expression::Children{seven,key}));
        EXPECT_THROW(serializer->build_filter(input,{dynamic},attributes),FilterTreeCaptured);
        EXPECT_TRUE(probe->filters().empty());
    });
}

TEST(NativeCachePruningContract, PruningRequiresCompatibleStatisticsAndLiteralTypes) {
    with_pruning([](auto serializer, auto probe, auto input, const auto &attributes, auto &) {
        using Type = duckdb::LogicalType;
        const auto key = attributes.front()->with_nullability(false);
        const auto nullable = key->with_nullability(true);
        const auto capture = [&](const c::Expression::Ptr &predicate, const cache::CacheRuntime::Attributes &stats) {
            EXPECT_THROW(serializer->build_filter(input, {predicate}, stats), FilterTreeCaptured);
        };
        capture(make<c::IsNull>(key), {nullable});
        EXPECT_TRUE(probe->filters().empty());
        capture(make<c::IsNull>(nullable), {key});
        ASSERT_EQ(probe->filters().size(), 1u);
        EXPECT_EQ(probe->filters().front()->kind(), Kind::HasNull);
        capture(make<c::IsNull>(key->with_data_type(Type::INTEGER)), {key});
        EXPECT_TRUE(probe->filters().empty());
        const auto narrow = make<c::Literal>(duckdb::Value::INTEGER(7));
        const auto wide = make<c::Literal>(duckdb::Value::BIGINT(8));
        capture(make<c::EqualTo>(narrow, key), {key});
        EXPECT_TRUE(probe->filters().empty());
        capture(make<c::In>(key, c::Expression::Children{wide, narrow}), {key});
        EXPECT_TRUE(probe->filters().empty());
    });
}

TEST(NativeCachePruningContract, MetadataByteSumUsesDefinedSignedLongWrapping) {
    class Batch final : public cache::SimpleMetricsCachedBatch {
    public:
        explicit Batch(std::vector<int64_t> values):sizes_(std::move(values)) {}
        int32_t num_rows() const override { return 0; }
        const std::vector<int64_t> &column_sizes_in_bytes() const override { return sizes_; }
    private:
        std::vector<int64_t> sizes_;
    };
    const auto maximum=std::numeric_limits<int64_t>::max();
    EXPECT_EQ(Batch(std::vector<int64_t>{}).size_in_bytes(),0);
    EXPECT_EQ(Batch({3,7}).size_in_bytes(),10);
    EXPECT_EQ(Batch({maximum,1}).size_in_bytes(),std::numeric_limits<int64_t>::min());
    EXPECT_EQ(Batch({maximum,maximum,2}).size_in_bytes(),0);
}

TEST(NativeCachePruningContract, SerializerAdmissionAndProjectionRejectBeforeRuntimeDecode) {
    with_pruning([](auto serializer,auto,auto input,const auto &attributes,auto &) {
        using Type=duckdb::LogicalType;
        EXPECT_FALSE(serializer->supports_columnar_input(attributes));
        EXPECT_TRUE(serializer->supports_columnar_output(c::PlanSchema{}));
        for (const auto &type : std::vector<Type>{Type::BOOLEAN,Type::TINYINT,Type::SMALLINT,Type::INTEGER,
                Type::BIGINT,Type::FLOAT,Type::DOUBLE}) {
            const c::PlanSchema schema{{{"field",type,true,{},{}}}};
            EXPECT_TRUE(serializer->supports_columnar_output(schema));
        }
        for (const auto &type : std::vector<Type>{Type::VARCHAR,Type::BLOB,Type::UTINYINT,Type::DATE,
                Type::DECIMAL(18,2),Type::LIST(Type::INTEGER)}) {
            const c::PlanSchema schema{{{"field",type,true,{},{}}}};
            EXPECT_FALSE(serializer->supports_columnar_output(schema));
        }
        lemo::sql::internal::SQLConf conf;
        const auto vectors=serializer->vector_types(attributes,conf);
        ASSERT_TRUE(vectors); EXPECT_EQ(*vectors,std::vector<std::string>(attributes.size(),"duckdb::Vector"));
        const auto empty=serializer->vector_types({},conf); ASSERT_TRUE(empty); EXPECT_TRUE(empty->empty());
        EXPECT_THROW(serializer->convert_columnar_batch_to_cached_batch(input,attributes,
            lemo::storage::StorageLevel::disk_only(),conf),std::logic_error);
        auto key=attributes.front();
        auto absent=make<c::AttributeReference>("absent",key->data_type());
        for (bool columnar : {false,true}) {
            const auto nullable = key->with_nullability(true);
            const auto required = key->with_nullability(false);
            const auto plain = key->with_data_type(Type::VARCHAR);
            const auto collated = key->with_data_type(Type::VARCHAR_COLLATION("nocase"));
            const auto expect_boundary = [&](const cache::CacheRuntime::Attributes &stored,
                    const cache::CacheRuntime::Attributes &selected, const char *message) {
                try {
                    if (columnar) (void)serializer->convert_cached_batch_to_columnar_batch(input, stored, selected, conf, {});
                    else (void)serializer->convert_cached_batch_to_internal_row(input, stored, selected, conf, {});
                    FAIL() << "cache decode without a scan accepted";
                } catch (const std::invalid_argument &error) {
                    EXPECT_STREQ(error.what(), message);
                }
            };
            const auto mismatch = "cached projection attribute absent or has inconsistent type";
            const auto missing_scan = "cache decode requires its actual scan region";
            expect_boundary(attributes, {absent}, mismatch);
            expect_boundary(attributes, {plain}, mismatch);
            expect_boundary({nullable}, {required}, mismatch);
            expect_boundary({collated}, {plain}, mismatch);
            expect_boundary({required}, {nullable}, missing_scan);
            expect_boundary(attributes, attributes, missing_scan);
        }
    });
}
}
