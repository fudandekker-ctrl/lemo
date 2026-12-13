#include "gtest_runner.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/catalyst/plans/logical/planning_native_hints.hpp"
#include <iostream>

namespace {
using namespace lemo::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
class Handler final:public HintErrorHandler {
    using Hints=std::vector<QualifiedNative<HintInfo>>;
    struct GCArgs{std::tuple<Hints,bool>fields;};friend struct NodeFactory<Handler>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Hints{},false}};}
public:
    Handler(PlanningOwnerAccess &access,GCArgs &&args)noexcept:HintErrorHandler(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{HintErrorHandler::Trace(v);fields_.Trace(v);}
    std::vector<HintInfo>overridden()const{std::vector<HintInfo>result;for(const auto &hint:fields_.get<0>())result.push_back(hint.get());return result;}
    void set_fail()const{fields_.get<1>()=true;}
    void hint_not_recognized(const std::string &,const std::vector<Expression::Ptr> &)const override{throw std::logic_error("unexpected callback");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected callback");}
    void join_not_found_for_join_hint(const HintInfo &)const override{throw std::logic_error("unexpected callback");}
    void join_hint_not_supported(const HintInfo &,const std::string &)const override{throw std::logic_error("unexpected callback");}
    void hint_overridden(const HintInfo &hint)const override{fields_.get<0>().push_back(qualify_native(hint));if(fields_.get<1>())throw std::runtime_error("hint conflict rejected");}
private:mutable PlanningFields<Hints,bool>fields_;
};
void strategy_membership_and_names() {
    const auto &all = JoinStrategyHint::strategies();
    check(all.size() == 4, "only four user strategy kinds");
    std::set<std::string> aliases;
    for (const auto &strategy : all) {
        check(!strategy.hint_aliases().empty(), "every user strategy has aliases");
        for (const auto &alias : strategy.hint_aliases()) check(aliases.insert(alias).second, "aliases must not overlap");
    }
    check(aliases.size() == 8 && BROADCAST.hint_aliases() == std::set<std::string>{"BROADCAST", "BROADCASTJOIN", "MAPJOIN"}, "broadcast aliases");
    check(SHUFFLE_MERGE.display_name() == "merge" && SHUFFLE_MERGE.hint_aliases().count("MERGEJOIN"), "merge aliases and display name differ");
    check(SHUFFLE_HASH.display_name() == "shuffle_hash" && SHUFFLE_REPLICATE_NL.display_name() == "shuffle_replicate_nl", "shuffle names");
    for (auto internal : {NO_BROADCAST_HASH, PREFER_SHUFFLE_HASH, NO_BROADCAST_AND_REPLICATION}) {
        check(internal.hint_aliases().empty(), "internal strategies have no user aliases");
        check(std::find(all.begin(), all.end(), internal) == all.end(), "internal strategies excluded from user set");
    }
    check(NO_BROADCAST_HASH.to_string() == "no_broadcast_hash" && PREFER_SHUFFLE_HASH.to_string() == "prefer_shuffle_hash" &&
        NO_BROADCAST_AND_REPLICATION.to_string() == "no_broadcast_and_replication", "internal strategy names");
}
auto merge_contracts() {
    auto handler=make<Handler>();
    const HintInfo none{}, broadcast{BROADCAST}, merge{SHUFFLE_MERGE}, hash{SHUFFLE_HASH};
    check(none.merge(none, *handler) == none && none.merge(broadcast, *handler) == broadcast && broadcast.merge(none, *handler) == broadcast,
        "optional strategies merge by first defined");
    check(broadcast.merge(broadcast, *handler) == broadcast && handler->overridden().empty(), "same hint has no warning");
    check(hash.merge(merge, *handler) == hash && handler->overridden() == std::vector<HintInfo>{merge}, "this strategy wins and callback names discarded other");
    check(hash.merge(broadcast, *handler) == hash && handler->overridden().back() == broadcast, "merge is not broadcast priority selection");
    check(broadcast.strategy == BROADCAST && hash.strategy == SHUFFLE_HASH, "merge preserves original objects");
    handler->set_fail();
    bool rejected = false;
    try { merge.merge(broadcast, *handler); } catch (const std::runtime_error &error) { rejected = std::string(error.what()) == "hint conflict rejected"; }
    check(rejected && merge.strategy == SHUFFLE_MERGE, "callback failure propagates without mutation");
    return handler;
}
void join_hint_presence_and_diagnostics() {
    const HintInfo none{}, broadcast{BROADCAST}, merge{SHUFFLE_MERGE};
    check(none.to_string() == "none" && broadcast.to_string() == "(strategy=broadcast)", "HintInfo diagnostic");
    check(JoinHint::NONE.is_empty() && JoinHint::NONE.to_string().empty(), "NONE has neither side");
    const JoinHint present_empty{none, std::nullopt};
    check(!present_empty.is_empty() && present_empty.to_string() == "leftHint=none", "present empty HintInfo differs from absent hint");
    check(JoinHint{broadcast, merge}.to_string() == "leftHint=(strategy=broadcast), rightHint=(strategy=merge)", "both side ordering");
    check(JoinHint{std::nullopt, broadcast}.to_string() == "rightHint=(strategy=broadcast)", "right-only diagnostic");
    check(!(JoinHint{broadcast, none} == JoinHint{broadcast, std::nullopt}), "hint value equality retains Option presence");
}
}

static int run_contract() {
    try {lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){strategy_membership_and_names();auto handler=merge_contracts();join_hint_presence_and_diagnostics();return handler;});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){check(access.borrow(root)->overridden()==std::vector<HintInfo>({HintInfo{SHUFFLE_MERGE},HintInfo{BROADCAST},HintInfo{BROADCAST}}),"Root retains complete conflict callback order including rejected merge across frames");}); std::cout << "Join hint descriptor contracts passed\n"; return 0; }
    catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystHints, JoinHintsAndRetainedDiagnosticsAcrossCollection) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
