#include "gtest_runner.hpp"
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
