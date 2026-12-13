#include "gtest_runner.hpp"
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
class Node : public TreeNode<Node> {
protected:
    Node(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : TreeNode(access, std::move(origin)) {}
};
using Ptr=Node::Ptr;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
class Number final : public LeafLike<Node> {
    friend struct lemo::catalyst::NodeFactory<Number>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<int> fields; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, int value) {
        auto origin = capture_origin();
        auto children = prepare_children(access, {});
        return {{std::move(origin), std::move(children), std::make_tuple(value)}};
    }
public:
    Number(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ~Number() noexcept override = default;
    int value() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Number"; }
    std::string arg_string(int32_t) const override { return std::to_string(value()); }
    std::string code_arguments() const override { return std::to_string(value()); }
    JsonFields json_fields() const override { return {{"value", std::to_string(value())}}; }
protected:
    bool same_parameters(const Node &other) const override { return value() == dynamic_cast<const Number &>(other).value(); }
    size_t parameter_hash() const override { return std::hash<int>{}(value()); }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "Number cannot have children"); return make_node<Number>(value());
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LITERAL}; }
private:
    PlanningFields<int> fields_;
};

using Executor=RuleExecutor<Node>;
class Decrement final : public Rule<Node> {
public:
    Decrement(PlanningOwnerAccess &access,std::string &&name) noexcept : Rule(access,std::move(name)) {}
    ~Decrement() noexcept override {++destroyed;}
    inline static unsigned destroyed=0;
    Ptr apply(const Ptr &input) const override {
        return make_node<Number>(std::max(0,dynamic_cast<const Number &>(*input).value()-1));
    }
    void link(PlanningOwnerAccess &access,const PlanningBorrow<const Executor> &executor) {
        back_=access.member(executor);
    }
    void Trace(cppgc::Visitor *visitor) const override {Rule::Trace(visitor);visitor->Trace(back_);}
private:
    cppgc::Member<const Executor> back_;
};
class SettingsObserver final : public lemo::execution::PlanningHeapObject {
public:
    explicit SettingsObserver(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
    ~SettingsObserver() noexcept override {++destroyed;last_provider_calls=provider_calls;last_log_calls=log_calls;}
    inline static unsigned destroyed=0;
    inline static unsigned last_provider_calls=0,last_log_calls=0;
    unsigned provider_calls=0, log_calls=0;
};
class ManagedExecutor final : public Executor {
public:
    using Fields=PlanningFields<StoredBatches,PlanningRuleExecutorSettings::Stored>;
    ManagedExecutor(PlanningOwnerAccess &access,Fields &&fields) noexcept : Executor(access),fields_(std::move(fields)) {}
    ~ManagedExecutor() noexcept override {++destroyed;}
    inline static unsigned destroyed=0;
    PlanningRuleExecutorSettings planning_settings() const {
        auto access=CurrentAccess::get();
        return FieldRead<PlanningRuleExecutorSettings::Stored>::read(access,fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override {Executor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override {return "ManagedExecutor";}
    RuleExecutorSettings settings() const override {
        auto access=CurrentAccess::get();return PlanningRuleExecutorSettings::read(access,fields_.get<1>());
    }
    std::vector<Batch> batches() const override {
        auto access=CurrentAccess::get();std::vector<Batch> result;
        for(const auto &batch:fields_.get<0>())result.push_back(Batch::load(access,batch));
        return result;
    }
private:
    Fields fields_;
};
class ProducerRuntime final : public lemo::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override {return false;}
    bool is_testing() const override {return false;}
};
void sql_conf_producer_contracts() {
    using SQLConf=lemo::sql::internal::SQLConf;
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<ManagedExecutor> root;
    std::weak_ptr<SQLConf> weak;
    {
        auto lease=NativeSQLConfLease::create();weak=lease.get();
        lease.get()->set_conf_string("spark.sql.planChangeValidation","false");
        lease.get()->set_conf_string("spark.sql.planChangeLog.level","debug");
        lease.get()->set_conf_string("spark.sql.planChangeLog.rules","Decrement");
        host.invoke([&](PlanningOwnerAccess &access) {
            auto sink=PlanningPlanChangeLogSettings::Sink::make(access,std::tuple<>{},
                +[](PlanningOwnerAccess &,const std::tuple<> &,PlanChangeLogLevel,const std::string &) {});
            const auto recipe=planning_rule_executor_settings_from_sql_conf(access,lease,sink);
            check(!recipe.testing && recipe.full_validation==std::optional<bool>(false) &&
                recipe.plan_change_log.level==PlanChangeLogLevel::Debug && recipe.plan_change_log.rules &&
                recipe.plan_change_log.rules->count("Decrement")==1 &&
                access.same_identity(recipe.plan_change_log.sink->state(),sink.state()),
                "SQLConf producer changed snapshot policy or typed sink identity");
            ManagedExecutor::Fields fields(std::make_tuple(Executor::StoredBatches{},recipe.store(access)));
            root=access.export_root(access.make_local<ManagedExecutor>(std::move(fields)));
        });
    }
    host.collect();check(!weak.expired(),"closed provider lost its actual same-identity SQLConf");
    host.invoke([&](PlanningOwnerAccess &access) {
        const auto recipe=access.borrow(root)->planning_settings();
        check(recipe.lightweight_validation_provider && (*recipe.lightweight_validation_provider)(),
            "SQLConf producer omitted the original live getter");
    });
    weak.lock()->set_conf_string("spark.sql.lightweightPlanChangeValidation","false");
    weak.lock()->set_conf_string("spark.sql.planChangeLog.level","error");
    host.invoke([&](PlanningOwnerAccess &access) {
        const auto recipe=access.borrow(root)->planning_settings();
        check(!(*recipe.lightweight_validation_provider)() && recipe.plan_change_log.level==PlanChangeLogLevel::Debug,
            "producer eagerly snapshotted the live getter or reread immutable per-execute metadata");
    });
    root.reset();host.collect();check(weak.expired(),"closed SQLConf provider retained a hidden native owner after collection");
    host.close();
}
}

static int run_contract() {
    try {
        lemo::sql::internal::SQLConf::set_runtime(std::make_shared<ProducerRuntime>());
        const auto rules_before=Decrement::destroyed;
        const auto executors_before=ManagedExecutor::destroyed;
        const auto observers_before=SettingsObserver::destroyed;
        Executor::reset_metrics();
        struct ResetMetrics { ~ResetMetrics() { Executor::reset_metrics(); } } reset_metrics;
        lemo::execution::PlanningHeapHost host;
        auto root=host.export_root([](PlanningOwnerAccess &access) {
            auto rule=access.make_local<Decrement>(std::string("Decrement"));
            Executor::Batch batch{"converge",Executor::fixed_point(8),{rule}};
            Executor::StoredBatches stored{batch.store(access)};
            auto observer=access.make_local<SettingsObserver>();
            using Captures=std::tuple<PlanningBorrow<SettingsObserver>>;
            PlanningRuleExecutorSettings settings;
            settings.lightweight_validation_provider=PlanningRuleExecutorSettings::Provider::make(access,Captures{observer},
                +[](PlanningOwnerAccess &,const Captures &captures) {++std::get<0>(captures)->provider_calls;return true;});
            settings.plan_change_log.sink=PlanningPlanChangeLogSettings::Sink::make(access,Captures{observer},
                +[](PlanningOwnerAccess &,const Captures &captures,PlanChangeLogLevel,const std::string &) {
                    ++std::get<0>(captures)->log_calls;
                });
            using SettingsCodec=FieldCodec<PlanningRuleExecutorSettings>;
            using SettingsStored=typename SettingsCodec::Stored;
            static_assert(std::is_same_v<typename FieldRead<SettingsStored>::Local,PlanningRuleExecutorSettings>,
                "stored settings must decode to the closed recipe, not a tuple or native callbacks");
            auto recipe=settings;
            recipe.testing=true;recipe.full_validation=false;recipe.lightweight_validation=false;
            const auto recipe_stored=SettingsCodec::store(access,recipe);
            const auto loaded=FieldRead<SettingsStored>::read(access,recipe_stored);
            check(loaded.testing && loaded.full_validation==std::optional<bool>(false) && !loaded.lightweight_validation,
                "closed recipe lost scalar settings");
            check(loaded.lightweight_validation_provider && loaded.plan_change_log.sink &&
                access.same_identity(loaded.lightweight_validation_provider->state(),settings.lightweight_validation_provider->state()) &&
                access.same_identity(loaded.plan_change_log.sink->state(),settings.plan_change_log.sink->state()),
                "closed recipe reconstructed different callback states");
            auto settings_stored=SettingsCodec::store(access,FieldRead<SettingsStored>::read(access,SettingsCodec::store(access,settings)));
            check(observer->provider_calls==0 && observer->log_calls==0,"closed settings reconstruction invoked callbacks");
            // None and Some(empty) must not merge while moving native filters.
            PlanningPlanChangeLogSettings filtered;
            filtered.rules=std::set<std::string>{};
            using Recipes=std::tuple<PlanningRuleExecutorSettings,PlanningPlanChangeLogSettings>;
            using RecipesStored=typename FieldCodec<Recipes>::Stored;
            static_assert(std::is_same_v<typename FieldRead<RecipesStored>::Local,Recipes>,
                "nested fields must reconstruct closed local configuration recipes");
            const auto recipes=FieldRead<RecipesStored>::read(access,FieldCodec<Recipes>::store(access,Recipes{settings,filtered}));
            const auto restored=PlanningPlanChangeLogSettings::read(access,std::get<1>(recipes).store(access));
            check(restored.rules && restored.rules->empty() && !restored.batches,"settings lost optional filter identity");
            ManagedExecutor::Fields fields(std::make_tuple(std::move(stored),std::move(settings_stored)));
            auto executor=access.make_local<ManagedExecutor>(std::move(fields));
            rule->link(access,executor);
            return executor;
        });
        host.collect();
        check(Decrement::destroyed==rules_before && ManagedExecutor::destroyed==executors_before && SettingsObserver::destroyed==observers_before,
            "traced Batch or settings closure lost its real graph edge");
        host.invoke([&](PlanningOwnerAccess &access) {
            auto executor=access.borrow(root);Executor::reset_metrics();
            auto output=executor->execute(make_node<Number>(3));
            check(dynamic_cast<const Number &>(*output).value()==0,"managed fixed point changed rule result");
            check(Executor::get_current_metrics().num_runs==4,"managed fixed point lost converging pass");
        });
        root.reset();host.collect();
        check(Decrement::destroyed==rules_before+1 && ManagedExecutor::destroyed==executors_before+1 && SettingsObserver::destroyed==observers_before+1,
            "unrooted executor-rule/settings closure graph was retained");
        check(SettingsObserver::last_provider_calls==1 && SettingsObserver::last_log_calls==5,
            "closed settings changed lazy provider or rule/batch/metrics logging order");
        host.close();std::cout<<"Managed rule batches and real cycles passed\n";return 0;
    } catch(const std::exception &error) {ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(CatalystManagedRules, ManagedRuleMetricsAndConfigurationLifetime) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystManagedRules, SqlConfProducerOwnershipAndLiveSettings) {
    lemo::sql::internal::SQLConf::set_runtime(std::make_shared<ProducerRuntime>());
    sql_conf_producer_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
