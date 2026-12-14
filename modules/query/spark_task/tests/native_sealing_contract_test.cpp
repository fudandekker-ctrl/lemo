#include "gtest_runner.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/common/cancelled.hpp"
#include "../../execution/tests/managed_physical_fixture.hpp"
#include "../../rdd/tests/context_fixture.hpp"

namespace lemo::test::seal_probe {
class Host final : public RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<ContextCleaner> cleaner() const override { return {}; }
private:
    int32_t next_ = 0;
};
class Services final : public NativeRDDPlanningServices {
public:
    enum class Failure { Ordinary, Cancellation, Allocation };
    static std::shared_ptr<Services> create(Failure failure) {
        auto result = std::shared_ptr<Services>(new Services(failure)); result->issued_ = result; return result;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing seal probe services");
        const auto issued = value->issued_.lock();
        if (issued.get() != value.get() || issued.owner_before(value) || value.owner_before(issued))
            throw std::invalid_argument("foreign seal probe services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++calls_;
        if (failure_ == Failure::Cancellation) throw Cancelled();
        if (failure_ == Failure::Allocation) throw std::bad_alloc();
        throw std::logic_error("seal probe ordinary compilation failure");
    }
    unsigned calls() const { return calls_; }
private:
    explicit Services(Failure failure) : failure_(failure) {}
    const Failure failure_;
    const std::shared_ptr<Host> context_ = std::make_shared<Host>();
    std::weak_ptr<Services> issued_;
    mutable unsigned calls_ = 0;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<lemo::test::seal_probe::Services>> {
    static auto prepare(std::shared_ptr<lemo::test::seal_probe::Services> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<lemo::test::seal_probe::Services> &value) {
        lemo::test::seal_probe::Services::validate(value);
    }
};
}
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using lemo::test::physical::make;
using Services = lemo::test::seal_probe::Services;
auto empty_rdd(const std::shared_ptr<Services> &services) {
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto physical = make<e::EmptyRelationExec>(logical);
    return make<lemo::NativeEmptyPlanningRDD>(physical,
        lemo::NativePlanningServicesAttachment::from(c::qualify_native(services)));
}

TEST(NativeSealingContract, OrdinaryFailureIsCachedWithoutReplacingOriginalCore) {
    lemo::test::physical::owner_run([] {
        auto services = Services::create(Services::Failure::Ordinary);
        const auto rdd = empty_rdd(services);
        const auto core = rdd->core();
        EXPECT_EQ(services->calls(), 0U);
        for (unsigned replay = 0; replay < 2; ++replay) {
            try { e::seal_native_rdd_compute(rdd); FAIL() << "expected seal failure"; }
            catch (const std::logic_error &error) {
                EXPECT_NE(std::string(error.what()).find("seal probe ordinary compilation failure"), std::string::npos);
            }
            EXPECT_EQ(services->calls(), 1U);
            EXPECT_EQ(rdd->core(), core);
        }
    });
}

TEST(NativeSealingContract, CancellationAndAllocationFailureLeaveSealingRetryable) {
    lemo::test::physical::owner_run([] {
        for (auto failure : {Services::Failure::Cancellation, Services::Failure::Allocation}) {
            auto services = Services::create(failure);
            const auto rdd = empty_rdd(services);
            const auto core = rdd->core();
            for (unsigned attempt = 1; attempt <= 2; ++attempt) {
                if (failure == Services::Failure::Cancellation)
                    EXPECT_THROW(e::seal_native_rdd_compute(rdd), lemo::Cancelled);
                else EXPECT_THROW(e::seal_native_rdd_compute(rdd), std::bad_alloc);
                EXPECT_EQ(services->calls(), attempt);
                EXPECT_EQ(rdd->core(), core);
            }
        }
    });
}
}
