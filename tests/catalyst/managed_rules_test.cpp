#include "cspark/catalyst/rules/rule_executor.hpp"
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
class ManagedExecutor final : public Executor {
public:
    using Fields=PlanningFields<StoredBatches>;
    ManagedExecutor(PlanningOwnerAccess &access,Fields &&fields) noexcept : Executor(access),fields_(std::move(fields)) {}
    ~ManagedExecutor() noexcept override {++destroyed;}
    inline static unsigned destroyed=0;
    void Trace(cppgc::Visitor *visitor) const override {Executor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override {return "ManagedExecutor";}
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
            ManagedExecutor::Fields fields(std::make_tuple(std::move(stored)));
            auto executor=access.make_local<ManagedExecutor>(std::move(fields));
            rule->link(access,executor);
            return executor;
        });
        host.collect();
        check(Decrement::destroyed==0 && ManagedExecutor::destroyed==0,"traced Batch lost its real rule edge");
        host.invoke([&](PlanningOwnerAccess &access) {
            auto executor=access.borrow(root);Executor::reset_metrics();
            auto output=executor->execute(make_node<Number>(3));
            check(dynamic_cast<const Number &>(*output).value()==0,"managed fixed point changed rule result");
            check(Executor::get_current_metrics().num_runs==4,"managed fixed point lost converging pass");
        });
        root.reset();host.collect();
        check(Decrement::destroyed==1 && ManagedExecutor::destroyed==1,"unrooted executor-rule cycle was retained");
        host.close();std::cout<<"Managed rule batches and real cycles passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
