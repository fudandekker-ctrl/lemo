#include "gtest_runner.hpp"
#include "lemo/spark_task/unary.hpp"
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include "lemo/spark_task/region.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>

namespace {
namespace d = duckdb;
namespace c = lemo::catalyst;
namespace e = lemo::execution;
template<class F> void refuses(F action, const char *reason) {
    try { action(); FAIL() << "expected refusal: " << reason; }
    catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
    }
}
struct RegionFixture {
    d::DuckDB database{nullptr};
    d::Connection connection{database};
    e::SparkPlan::Attributes columns;
    e::SparkPlan::Ptr boundary;
    explicit RegionFixture(c::PlanningOwnerAccess &access) {
        columns = {c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, true),
            c::NodeFactory<c::AttributeReference>::make(access, "payload", d::LogicalType::VARCHAR, true)};
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, columns);
        boundary = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
    }
    lemo::NativeTaskRegionOptions options() {
        lemo::NativeTaskRegionOptions result;
        result.allocate_index = [next = uint64_t(18000)]() mutable { return d::TableIndex(next++); };
        return result;
    }
    lemo::NativeTaskInputBinding input() {
        return {boundary, [this](d::Connection &, const lemo::NativeTaskIndexAllocator &) {
            return lemo::compile_native_empty_output(columns, d::TableIndex(17000));
        }};
    }
};

TEST(TaskRegionContract, BoundaryBindingsRequireExactIdentityAndCompleteUse) {
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        RegionFixture f(access); auto input = f.input();
        refuses([&] { lemo::compile_native_task_region(f.connection, {}, {input}, f.options()); }, "requires a root and owning index allocator");
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {input}, {}); }, "requires a root and owning index allocator");
        auto no_boundary = input; no_boundary.boundary = {};
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {no_boundary}, f.options()); }, "boundary and provider are required");
        auto no_provider = input; no_provider.build = {};
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {no_provider}, f.options()); }, "boundary and provider are required");
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {input, input}, f.options()); }, "Duplicate physical identity");
        auto clone = f.boundary->clone();
        ASSERT_TRUE(clone->fast_equals(*f.boundary)); ASSERT_NE(clone, f.boundary);
        auto unused = input; unused.boundary = clone;
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {input, unused}, f.options()); }, "unused input boundary bindings");
        EXPECT_NO_THROW(lemo::compile_native_task_region(f.connection, f.boundary, {input}, f.options()));
    });
}

TEST(TaskRegionContract, ProviderMustReturnExactNativeLayoutBeforeOutputIsSealed) {
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        RegionFixture f(access); auto input = f.input();
        auto missing = input;
        missing.build = [](d::Connection &, const lemo::NativeTaskIndexAllocator &) -> d::unique_ptr<d::LogicalOperator> { return {}; };
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {missing}, f.options()); }, "provider returned no subtree");
        auto wrong_width = input;
        wrong_width.build = [](d::Connection &, const lemo::NativeTaskIndexAllocator &) {
            return lemo::compile_native_empty_output({}, d::TableIndex(17000));
        };
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {wrong_width}, f.options()); }, "output width differs");
        auto wrong_type = input;
        wrong_type.build = [&](d::Connection &, const lemo::NativeTaskIndexAllocator &) {
            return lemo::compile_native_empty_output({f.columns[1], f.columns[0]}, d::TableIndex(17000));
        };
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {wrong_type}, f.options()); }, "output type differs");
        auto native = lemo::compile_native_task_region(f.connection, f.boundary, {input}, f.options());
        ASSERT_TRUE(native); ASSERT_EQ(native->type, d::LogicalOperatorType::LOGICAL_PROJECTION);
        ASSERT_EQ(native->expressions.size(), 2U);
        EXPECT_EQ(native->types[0], d::LogicalType::BIGINT); EXPECT_EQ(native->types[1], d::LogicalType::VARCHAR);
        for (size_t i = 0; i < 2; ++i) {
            ASSERT_EQ(native->expressions[i]->GetExpressionClass(), d::ExpressionClass::BOUND_COLUMN_REF);
            EXPECT_EQ(native->expressions[i]->Cast<d::BoundColumnRefExpression>().Binding(),
                d::ColumnBinding(d::TableIndex(17000), d::ProjectionIndex(i)));
        }
    });
}

TEST(TaskRegionContract, ExternalAndAllocatedNativeIndicesShareOneCollisionDomain) {
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        RegionFixture f(access); auto input = f.input();
        auto collide_with_external = f.options();
        collide_with_external.allocate_index = [] { return d::TableIndex(17000); };
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {input}, collide_with_external); }, "allocator returned a colliding index");
        auto allocated = input;
        allocated.build = [&](d::Connection &, const lemo::NativeTaskIndexAllocator &allocate) {
            return lemo::compile_native_empty_output(f.columns, allocate());
        };
        auto repeated = f.options(); repeated.allocate_index = [] { return d::TableIndex(18000); };
        refuses([&] { lemo::compile_native_task_region(f.connection, f.boundary, {allocated}, repeated); }, "allocator returned a colliding index");
        EXPECT_NO_THROW(lemo::compile_native_task_region(f.connection, f.boundary, {allocated}, f.options()));
    });
}
}

namespace {
class CountingEmpty final : public d::LogicalEmptyResult {
public:
    explicit CountingEmpty(size_t &resolutions)
        : d::LogicalEmptyResult({d::LogicalType::BIGINT, d::LogicalType::VARCHAR},
              {{d::TableIndex(17000), d::ProjectionIndex(0)}, {d::TableIndex(17000), d::ProjectionIndex(1)}}),
          resolutions_(resolutions) {}
protected:
    void ResolveTypes() override { ++resolutions_; d::LogicalEmptyResult::ResolveTypes(); }
private:
    size_t &resolutions_;
};
TEST(TaskRegionContract, ProjectFilterDepthDoesNotRepeatResolvedInputTypeDerivation) {
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        RegionFixture f(access);
        for (bool incremental : {false, true}) {
            for (size_t depth : {size_t(1), size_t(32), size_t(128)}) {
                auto root = f.boundary;
                auto condition = c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true));
                size_t resolutions = 0;
                d::unique_ptr<d::LogicalOperator> native = d::make_uniq<CountingEmpty>(resolutions);
                native->ResolveOperatorTypes();
                for (size_t i = 0; i < depth; ++i) {
                    auto filter = c::NodeFactory<e::FilterExec>::make(access, condition, root);
                    native = lemo::compile_native_filter(f.connection, *filter, std::move(native), incremental);
                    auto project = c::NodeFactory<e::ProjectExec>::make(access,
                        e::ProjectExec::NamedList{f.columns[0], f.columns[1]}, filter);
                    native = lemo::compile_native_project(f.connection, *project, std::move(native),
                        d::TableIndex(18000 + i), incremental);
                    root = project;
                }
                // Adding unchanged wrappers must not revisit their resolved input.
                if (incremental) EXPECT_LE(resolutions, size_t(3)) << "depth=" << depth;
                else EXPECT_GE(resolutions, depth);
                RecordProperty(std::string("input_type_visits_") + (incremental ? "incremental_" : "recursive_") +
                    std::to_string(depth), int(resolutions));
                const auto types = native->types;
                EXPECT_EQ(types, (d::vector<d::LogicalType>{d::LogicalType::BIGINT, d::LogicalType::VARCHAR}));
                native->ResolveOperatorTypes();
                EXPECT_EQ(native->types, types);
            }
        }
        // Exercise the actual closed-region caller separately from deep native
        // construction, whose cost contract must not depend on owner stack size.
        auto condition = c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true));
        auto filter = c::NodeFactory<e::FilterExec>::make(access, condition, f.boundary);
        auto project = c::NodeFactory<e::ProjectExec>::make(access,
            e::ProjectExec::NamedList{f.columns[0], f.columns[1]}, filter);
        size_t resolutions = 0;
        lemo::NativeTaskInputBinding input{f.boundary,
            [&](d::Connection &, const lemo::NativeTaskIndexAllocator &) {
                return d::make_uniq<CountingEmpty>(resolutions);
            }};
        auto native = lemo::compile_native_task_region(f.connection, project, {input}, f.options());
        EXPECT_LE(resolutions, size_t(3));
        EXPECT_EQ(native->types, (d::vector<d::LogicalType>{d::LogicalType::BIGINT, d::LogicalType::VARCHAR}));

    });
}
}
