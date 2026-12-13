#include "gtest_runner.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include <iostream>
#include <sstream>
namespace {
using namespace lemo::catalyst;
using namespace lemo::execution;
using SQLConf=lemo::sql::internal::SQLConf;
const char *deprecated="spark.sql.sources.schemaStringLengthThreshold";
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class F> void rejects(F &&action) {
    try {action();}catch(const std::invalid_argument &){return;}
    throw std::runtime_error("unsafe SQLConf attachment accepted");
}
class Runtime final : public lemo::sql::internal::SQLConfRuntime {
public:bool is_scheduler_event_loop_thread() const override {return false;}bool is_testing() const override {return false;}
};
struct CaptureClog {
    std::ostringstream text;
    std::streambuf *previous=std::clog.rdbuf(text.rdbuf());
    ~CaptureClog(){std::clog.rdbuf(previous);}
};
class Target final : public PlanningHeapObject {
public:
    using Warning=PlanningSQLConfWarningScope::Warning;
    using CallbackField=typename FieldCodec<Warning>::Stored;
    using Fields=PlanningFields<QualifiedNative<NativeSQLConfLease>,std::optional<CallbackField>,std::vector<std::string>>;
    Target(PlanningOwnerAccess &access,Fields &&fields) noexcept : PlanningHeapObject(access),fields_(std::move(fields)) {}
    ~Target() noexcept override {++destroyed;}
    inline static unsigned destroyed=0;
    void install(PlanningOwnerAccess &access,Warning warning) {fields_.get<1>()=FieldCodec<Warning>::store(access,warning);}
    void record(const std::string &message) const {fields_.get<2>().push_back(message);}
    size_t count() const {return fields_.get<2>().size();}
    bool has_deprecation() const {return count() && fields_.get<2>().front().find("deprecated in Spark v3.2")!=std::string::npos;}
    Warning warning() const {auto access=CurrentAccess::get();return FieldRead<CallbackField>::read(access,*fields_.get<1>());}
    const NativeSQLConfLease &lease() const {return fields_.get<0>().get();}
    void Trace(cppgc::Visitor *visitor) const override {fields_.Trace(visitor);}
private:mutable Fields fields_;
};
auto make_target(PlanningOwnerAccess &access,NativeSQLConfLease lease) {
    Target::Fields fields(std::make_tuple(qualify_native(std::move(lease)),std::optional<Target::CallbackField>{},std::vector<std::string>{}));
    auto target=access.make_local<Target>(std::move(fields));
    using Captures=std::tuple<PlanningBorrow<Target>>;
    auto warning=Target::Warning::make(access,Captures{target},
        +[](PlanningOwnerAccess &,const Captures &captures,const std::string &message){std::get<0>(captures)->record(message);});
    target->install(access,warning);return target;
}
void provenance() {
    auto lease=NativeSQLConfLease::create();auto conf=lease.get();
    auto same=NativeSQLConfLease::acquire(conf);
    check(same.get()==conf && same.get().get()==conf.get(),"lease cloned the source SQLConf");
    SQLConf::Ptr same_owner_alias(conf,conf.get());
    check(NativeSQLConfLease::acquire(same_owner_alias).get()==conf,"same canonical control-block alias rejected");
    conf->set_conf_string("spark.sql.fixture.planning.live","before");
    lease.get()->set_conf_string("spark.sql.fixture.planning.live","after");
    check(same.get()->get_conf_string("spark.sql.fixture.planning.live")=="after","lease captured a stale snapshot");
    SQLConf::with_existing_conf(conf,[&]{check(SQLConf::get()==conf,"planning lease changed active SQLConf identity");});
    rejects([]{NativeSQLConfLease::acquire({});});
    rejects([]{NativeSQLConfLease::acquire(std::make_shared<SQLConf>());});
    struct Derived final : SQLConf {};
    rejects([]{NativeSQLConfLease::acquire(std::make_shared<Derived>());});
    struct Wrapper {SQLConf::Ptr original;std::shared_ptr<int> hidden;};
    auto wrapper=std::make_shared<Wrapper>(Wrapper{conf,std::make_shared<int>(1)});
    SQLConf::Ptr alias(wrapper,conf.get());rejects([&]{NativeSQLConfLease::acquire(alias);});
    SQLConf::Ptr custom(conf.get(),[keep=conf](SQLConf *){(void)keep;});
    rejects([&]{NativeSQLConfLease::acquire(custom);});
    auto warned=std::make_shared<SQLConf>([](const std::string &){});
    rejects([&]{NativeSQLConfLease::acquire(warned);});
    // The rejected ownership must be an actual planning Root, not just a
    // same-address native marker. Its release stays with the submitting owner.
    PlanningHeapHost host;
    PlanningRoot<Target> hidden_root;
    std::weak_ptr<SQLConf> hidden_conf;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto hidden_lease=NativeSQLConfLease::create();hidden_conf=hidden_lease.get();
        hidden_root=access.export_root(make_target(access,std::move(hidden_lease)));
    });
    struct RootWrapper {SQLConf::Ptr original;PlanningRoot<Target> hidden;};
    auto rooted_wrapper=std::make_shared<RootWrapper>(RootWrapper{conf,std::move(hidden_root)});
    SQLConf::Ptr rooted_alias(rooted_wrapper,conf.get());
    rejects([&]{NativeSQLConfLease::acquire(rooted_alias);});
    SQLConf::Ptr rooted_deleter(conf.get(),[keep=rooted_wrapper](SQLConf *){(void)keep;});
    rejects([&]{NativeSQLConfLease::acquire(rooted_deleter);});
    rooted_wrapper.reset();rooted_alias.reset();host.collect();
    check(!hidden_conf.expired(),"custom deleter counterexample no longer owns its actual planning Root");
    rooted_deleter.reset();host.collect();
    check(hidden_conf.expired(),"rejected control block was retained by SQLConf qualification");
    host.close();
    auto qualified=qualify_native(lease);qualified.get().validate();
}
void warning_routing_and_cycles() {
    PlanningHeapHost host;
    std::weak_ptr<SQLConf> retained;
    const auto before=Target::destroyed;
    auto root=host.export_root([&](PlanningOwnerAccess &access){
        auto lease=NativeSQLConfLease::create();retained=lease.get();return make_target(access,std::move(lease));
    });
    host.collect();check(!retained.expired() && Target::destroyed==before,"qualified lease or warning target lost rooted ownership");
    host.invoke([&](PlanningOwnerAccess &access){
        auto a=access.borrow(root),b=make_target(access,NativeSQLConfLease::create()),inner=make_target(access,a->lease());
        rejects([&]{PlanningSQLConfWarningScope invalid(a->lease(),{});});
        {
            PlanningSQLConfWarningScope outer(a->lease(),a->warning());
            a->lease().get()->set_conf_string(deprecated,"8");
            check(a->count()==1 && a->has_deprecation(),"real deprecated set did not reach typed warning");
            {
                auto nested=std::make_unique<PlanningSQLConfWarningScope>(b->lease(),b->warning());
                a->lease().get()->unset_conf(deprecated);
                b->lease().get()->set_conf_string(deprecated,"9");
                check(a->count()==2 && b->count()==1,"different SQLConf scope swallowed the outer identity warning");
                {
                    PlanningSQLConfWarningScope same(a->lease(),inner->warning());
                    a->lease().get()->set_conf_string(deprecated,"10");
                    check(inner->count()==1 && a->count()==2,"same SQLConf warning did not use innermost scope");
                }
                a->lease().get()->unset_conf(deprecated);
                check(a->count()==3,"nested warning scope did not restore outer dispatch");
                CaptureClog fallback;
                auto unrelated=NativeSQLConfLease::create();unrelated.get()->set_conf_string(deprecated,"11");
                check(fallback.text.str().find("deprecated in Spark v3.2")!=std::string::npos,
                    "unmatched planning warning scope lost original clog fallback");
            }
            unsigned native_warnings=0;
            SQLConf native([&](const std::string &){++native_warnings;});
            struct CatchAll final : SQLConf::WarningObserver {
                unsigned calls=0;bool on_warning(const SQLConf &,const std::string &) override {++calls;return true;}
            } observer;
            {SQLConf::WarningScope low(observer);native.set_conf_string(deprecated,"12");native.unset_conf(deprecated);}
            check(native_warnings==2 && observer.calls==0,"original native Warning lost priority to observers");
            check(a->count()==3 && inner->count()==1 && b->count()==1,"native Warning leaked into planning callbacks");
        }
        {
            CaptureClog fallback;a->lease().get()->set_conf_string(deprecated,"13");
            check(fallback.text.str().find("deprecated in Spark v3.2")!=std::string::npos,
                "leaving planning warning scope did not restore clog fallback");
        }
    });
    host.collect();check(!retained.expired(),"scope exit incorrectly released externally rooted target");
    root.reset();host.collect();check(retained.expired() && Target::destroyed==before+3,
        "typed warning target/closure cycle or native lease leaked after final root release");
    host.close();
}
}

TEST(CatalystPlanningSqlConf, Provenance) {
    provenance();
}

TEST(CatalystPlanningSqlConf, WarningRoutingAndCycles) {
    warning_routing_and_cycles();
}

int main(int argc, char **argv) {
    SQLConf::set_runtime(std::make_shared<Runtime>());
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
