#pragma once
// Real immutable DuckDB results and source RDD services shared by completed-result tests.
#include "lemo/cli/native_plan_result.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "managed_physical_fixture.hpp"
#include "../../../distributed/rdd/tests/context_fixture.hpp"
namespace lemo::test::completed {
namespace e = lemo::execution;
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::physical::make;
class Host final : public lemo::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<lemo::scheduler::LiveListenerBus> listener_bus() const override { return bus_; }
private:
    const std::shared_ptr<lemo::scheduler::LiveListenerBus> bus_ = std::make_shared<lemo::scheduler::LiveListenerBus>(std::make_shared<lemo::SparkConf>(false));
    int32_t next_ = 0;
};
class Services final : public lemo::NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create() {
        auto result = std::shared_ptr<Services>(new Services); result->issued_ = result; return result;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing completed-result services");
        const auto issued = value->issued_.lock();
        if (issued.get() != value.get() || issued.owner_before(value) || value.owner_before(issued))
            throw std::invalid_argument("foreign completed-result services");
    }
    std::shared_ptr<lemo::SparkContext> spark_context() const override { return host_; }
    std::shared_ptr<Host> host() const { return host_; }
    std::unique_ptr<lemo::NativeRDDCompileSession> open_compile_session() const override {
        throw std::logic_error("completed rows must never compile a Task or replay a command");
    }
private:
    Services() = default;
    std::weak_ptr<Services> issued_;
    const std::shared_ptr<Host> host_ = std::make_shared<Host>();
};
class Task final : public lemo::TaskContextImpl {
public:
    Task(int32_t partition, int32_t partitions, std::shared_ptr<lemo::executor::TaskMetrics> metrics = {})
        : TaskContextImpl(1, 0, partition, 700 + partition, 0, partitions, {}, std::make_shared<lemo::LocalProperties>(), {}, std::move(metrics), 1) {}
};
inline std::shared_ptr<const lemo::NativeLocalRelationData> native_rows(const lemo::NativePlanningConnection &connection, const std::string &sql) {
    auto query = connection.get()->Query(sql); if (query->HasError()) query->ThrowError();
    std::vector<d::unique_ptr<d::DataChunk>> owned;
    std::vector<std::reference_wrapper<d::DataChunk>> chunks;
    while (auto batch = query->Fetch()) owned.push_back(std::move(batch));
    for (auto &batch : owned) chunks.emplace_back(*batch);
    return std::make_shared<lemo::NativeLocalRelationData>(connection, query->GetTypes(), chunks);
}
inline e::SparkPlan::Attributes attributes(e::CollectedPlanResult::Ptr rows) {
    e::SparkPlan::Attributes output;
    for (size_t i = 0; i < rows->types().size(); ++i)
        output.push_back(make<c::AttributeReference>("c" + std::to_string(i), rows->types()[i]));
    return output;
}
} // namespace lemo::test::completed
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<lemo::test::completed::Services>> {
    static auto prepare(std::shared_ptr<lemo::test::completed::Services> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<lemo::test::completed::Services> &value) { lemo::test::completed::Services::validate(value); }
};
} // namespace lemo::catalyst
