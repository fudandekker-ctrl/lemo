#include "cspark/catalyst/rules/planning_rules_settings.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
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
    friend struct cspark::catalyst::NodeFactory<Number>;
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
    std::string arg_string(size_t) const override { return std::to_string(value()); }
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
class SettingsObserver final : public cspark::execution::PlanningHeapObject {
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
}
int main() {
    try {
        cspark::execution::PlanningHeapHost host;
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
            auto settings_stored=settings.store(access);
            // None and Some(empty) must not merge while moving native filters.
            PlanningPlanChangeLogSettings filtered;
            filtered.rules=std::set<std::string>{};
            const auto restored=PlanningPlanChangeLogSettings::read(access,filtered.store(access));
            check(restored.rules && restored.rules->empty() && !restored.batches,"settings lost optional filter identity");
            ManagedExecutor::Fields fields(std::make_tuple(std::move(stored),std::move(settings_stored)));
            auto executor=access.make_local<ManagedExecutor>(std::move(fields));
            rule->link(access,executor);
            return executor;
        });
        host.collect();
        check(Decrement::destroyed==0 && ManagedExecutor::destroyed==0 && SettingsObserver::destroyed==0,
            "traced Batch or settings closure lost its real graph edge");
        host.invoke([&](PlanningOwnerAccess &access) {
            auto executor=access.borrow(root);Executor::reset_metrics();
            auto output=executor->execute(make_node<Number>(3));
            check(dynamic_cast<const Number &>(*output).value()==0,"managed fixed point changed rule result");
            check(Executor::get_current_metrics().num_runs==4,"managed fixed point lost converging pass");
        });
        root.reset();host.collect();
        check(Decrement::destroyed==1 && ManagedExecutor::destroyed==1 && SettingsObserver::destroyed==1,
            "unrooted executor-rule/settings closure graph was retained");
        check(SettingsObserver::last_provider_calls==1 && SettingsObserver::last_log_calls==5,
            "closed settings changed lazy provider or rule/batch/metrics logging order");
        host.close();std::cout<<"Managed rule batches and real cycles passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
