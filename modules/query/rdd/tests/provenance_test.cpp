#include "gtest_runner.hpp"
#include "lemo/rdd/call_site.hpp"
#include "lemo/rdd/operation_scope.hpp"
#include "lemo/rdd/rdd_info.hpp"
#include <algorithm>
#include <future>
#include <iostream>
#include <set>
#include <type_traits>
namespace {
using Scope = lemo::rdd::RDDOperationScope;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &part) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(part) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit unsupported path");
}
void call_sites() {
    using lemo::util::CallSite;
    check(CallSite::empty() == CallSite{"", ""}, "source empty call site");
    check(std::string(CallSite::SHORT_FORM) == "callSite.short" &&
        std::string(CallSite::LONG_FORM) == "callSite.long", "source property keys");
    CallSite a{"map at query.sql:7", "full\ncall stack"}, same = a;
    check(a == same && a.hash_code() == same.hash_code(), "case class value equality and native hash agreement");
    static_assert(std::is_const_v<decltype(CallSite::short_form)> && std::is_const_v<decltype(CallSite::long_form)>);
    check(a != CallSite{"", a.long_form}, "empty short form is a value");
    check(a != CallSite{a.short_form, ""}, "long form is independently compared");
}
void identity_and_ancestry() {
    const int64_t first = Scope::next_scope_id();
    auto explicit_id = std::make_shared<Scope>("", Scope::Parent{}, "not-an-integer");
    check(explicit_id->name.empty() && explicit_id->id == "not-an-integer" &&
        Scope::next_scope_id() == first + 1, "explicit IDs bypass counter and have no source integer/nonempty gate");
    auto root = std::make_shared<Scope>("scope1");
    auto child = std::make_shared<Scope>("scope2", root);
    auto leaf = std::make_shared<Scope>("scope3", child);
    check(root->id == std::to_string(first + 2) && child->id == std::to_string(first + 3) &&
        leaf->id == std::to_string(first + 4), "source default ID string conversion from this case's counter position");
    check(root->get_all_scopes() == std::vector<Scope::Ptr>{root} &&
        child->get_all_scopes() == std::vector<Scope::Ptr>({root, child}) &&
        leaf->get_all_scopes() == std::vector<Scope::Ptr>({root, child, leaf}),
        "RDDOperationScopeSuite outermost-to-self oracle preserves original references");
    auto copy_root = std::make_shared<Scope>(root->name, Scope::Parent{}, root->id);
    auto copy_child = std::make_shared<Scope>(child->name, copy_root, child->id);
    check(child->equals(*copy_child) && child->hash_code() == copy_child->hash_code(),
        "source full structural equality, not parent pointer identity");
    check(!child->equals(Scope("different", root, child->id)) &&
        !child->equals(Scope(child->name, root, "other")) &&
        !child->equals(Scope(child->name, {}, child->id)), "id alone cannot define equality");
    auto some_null = std::make_shared<Scope>("scope1", Scope::Parent{Scope::Ptr{}}, root->id);
    check(!root->equals(*some_null) && some_null->equals(Scope("scope1", Scope::Parent{Scope::Ptr{}}, root->id)),
        "source None and Some(null) remain distinct values");
    rejects([&] { some_null->get_all_scopes(); }, "parent is null");
    lemo::storage::RDDInfo info(1, "rdd", 2, lemo::storage::StorageLevel::none(), false, {}, "site", leaf);
    check(info.scope && *info.scope == leaf, "RDDInfo now retains the real permanent scope object");
    rejects([&] { leaf->to_json(); }, "JSON mapping is not connected");
    rejects([&] { leaf->to_string(); }, "JSON mapping is not connected");
    rejects([] { Scope::from_json("{}"); }, "JSON mapping is not connected");
}
void concurrent_ids() {
    const int64_t first = Scope::next_scope_id();
    std::vector<int32_t> ids;std::vector<std::future<std::vector<int32_t>>> workers;
    for (int i = 0; i < 4; ++i) workers.push_back(std::async(std::launch::async, [] {
        std::vector<int32_t> local;
        for (int j = 0; j < 500; ++j) local.push_back(Scope::next_scope_id());
        return local;
    }));
    for (auto &worker : workers) {
        const auto local = worker.get();
        ids.insert(ids.end(), local.begin(), local.end());
    }
    std::sort(ids.begin(), ids.end());
    check(ids.size() == 2000 && ids.front() == first + 1 && ids.back() == first + 2000 &&
        std::adjacent_find(ids.begin(), ids.end()) == ids.end(), "one process counter across callers, no lost or duplicated allocation");
}
}

TEST(RddProvenance, CallSites) {
    call_sites();
}

TEST(RddProvenance, IdentityAndAncestry) {
    identity_and_ancestry();
}

TEST(RddProvenance, ConcurrentIds) {
    concurrent_ids();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
