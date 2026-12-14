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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/planning_failure_value.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>

namespace {
using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void structured_fields_and_detachment(lemo::execution::PlanningOwnerAccess &access) {
    auto sql = std::make_shared<std::u16string>(u"select missing");
    auto trace = std::make_shared<std::vector<StackTraceElement>>(
        std::vector<StackTraceElement>{{u"method", u"description"}});
    Origin origin;
    origin.line = 7;
    origin.start_position = 3;
    origin.start_index = 4;
    origin.stop_index = 12;
    origin.sql_text = sql;
    origin.object_type = u"VIEW";
    origin.object_name = u"v";
    origin.stack_trace = trace;
    origin.foreign_error_context = std::make_pair(std::u16string(u"python"), std::u16string(u"frame"));
    const std::map<std::string, std::string> expected_parameters{{"objectName", "missing"}};
    const auto original_cause = std::make_exception_ptr(std::runtime_error("cause"));
    const AnalysisException error("UNRESOLVED_COLUMN", "42703", expected_parameters,
        origin, "original simple message", original_cause);
    check(bool(error.cause), "raw cause constructor exports its actual failure handle");
    const auto cause = PlanningFailure::import_handle(access, error.cause);
    check(cause && cause->matches_native_exception(original_cause), "cause handle retains the original native exception identity");
    std::exception_ptr replayed_cause;
    try { error.cause.rethrow(); } catch (...) { replayed_cause = std::current_exception(); }
    check(replayed_cause == original_cause, "cause facade rethrows the original native exception");
    const auto value = PlanningFailureValue::from_exception(error);
    check(value.has_value(), "AnalysisException must be captured");
    check(value->kind() == PlanningFailureKind::Analysis, "analysis kind");
    check(value->condition() == "UNRESOLVED_COLUMN" && value->sql_state() == "42703", "original identity");
    check(value->parameters() == expected_parameters, "original parameters");
    check(value->get_simple_message() == "original simple message", "original simple message");
    *sql = u"changed";
    trace->front().method_name = u"changed";
    const auto &o = value->origin();
    check(o.line == 7 && o.start_position == 3 && o.start_index == 4 && o.stop_index == 12, "all origin offsets");
    check(o.sql_text == std::optional<std::u16string>(u"select missing"), "SQL text detached");
    check(o.object_type == std::optional<std::u16string>(u"VIEW") &&
          o.object_name == std::optional<std::u16string>(u"v"), "origin object");
    check(o.stack_trace && o.stack_trace->size() == 1 &&
          o.stack_trace->front().method_name == u"method" &&
          o.stack_trace->front().description == u"description", "stack detached");
    check(o.foreign_error_context == std::make_optional(std::make_pair(
        std::u16string(u"python"), std::u16string(u"frame"))), "foreign context");
}
void distinct_kinds_and_simple_message(lemo::execution::PlanningOwnerAccess &access) {
    const AnalysisException base("INTERNAL_ERROR", "XX000", {}, {}, "same message");
    const auto plan = NodeFactory<OneRowRelation>::make(access);
    const auto logical = access.cast<const LogicalPlan>(plan);
    const ExtendedAnalysisException extended(base, logical);
    const auto actual_plan = extended.plan();
    check(actual_plan && access.same_identity(access.borrow(actual_plan), logical),
        "extended facade retains the same actual checked plan through its explicit Root");
    const auto record = PlanningFailure::import_handle(access, extended.failure());
    check(record && access.same_identity(record->actual(), access.cast<const AnyTreeNode>(logical)),
        "extended failure record traces the original checked plan");
    const CatalystInternalError internal("same message", {});
    const auto a = PlanningFailureValue::from_exception(base);
    const auto e = PlanningFailureValue::from_exception(extended);
    const auto i = PlanningFailureValue::from_exception(internal);
    check(a && e && i, "known structured errors");
    check(a->kind() == PlanningFailureKind::Analysis &&
          e->kind() == PlanningFailureKind::ExtendedAnalysis &&
          i->kind() == PlanningFailureKind::Internal, "same fields must not merge types");
    check(e->condition() == "INTERNAL_ERROR" && e->sql_state() == "XX000" &&
          e->parameters().empty() && e->get_simple_message() == "same message", "extended source fields");
    check(extended.get_message() != e->get_simple_message(), "plan rendering is not simple message");
    check(i->condition() == "INTERNAL_ERROR" && i->sql_state() == "XX000" &&
          i->parameters().empty() && i->get_simple_message() == "same message", "internal source fields");
    check(!i->origin().sql_text && !i->origin().stack_trace && !i->origin().line, "absent origin stays absent");
    const ExplicitlyUnsupportedResolverFeature unsupported("fixture feature");
    const auto u = PlanningFailureValue::from_exception(unsupported);
    check(u && u->kind() == PlanningFailureKind::UnsupportedResolver, "explicit unsupported kind");
    check(u->condition().empty() && u->sql_state().empty() && u->parameters().empty(), "no invented structured fields");
    check(u->get_simple_message() == "The single-pass analyzer cannot process this query or command because it does not yet support fixture feature.", "unsupported owner message");
}
void reject_unknown_types() {
    struct DerivedAnalysis : AnalysisException { using AnalysisException::AnalysisException; };
    const DerivedAnalysis derived("X", "00000", {}, {}, "derived");
    const std::runtime_error native_bridge("native bridge error");
    const UnsupportedAnalysisPath missing_port("native bridge");
    check(!PlanningFailureValue::from_exception(derived), "unknown dynamic type cannot be sliced");
    check(!PlanningFailureValue::from_exception(native_bridge), "ordinary native error is not resolver fallback");
    check(!PlanningFailureValue::from_exception(missing_port), "missing port is not explicit unsupported");
    // Non-standard throws have no std::exception reference and no capture path.
    bool escaped = false;
    try { throw 42; } catch (const std::exception &) { check(false, "nonstandard native bridge accepted"); }
    catch (int value) { escaped = value == 42; }
    check(escaped, "nonstandard failure remains caller policy");
}
} // namespace

TEST(PlanningFailureValue, StructuredFieldsAndDetachment) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &access) {
        structured_fields_and_detachment(access);
    });
    host.collect();
    host.close();
}

TEST(PlanningFailureValue, DistinctKindsAndSimpleMessage) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &access) {
        distinct_kinds_and_simple_message(access);
    });
    host.collect();
    host.close();
}

TEST(PlanningFailureValue, StructuredFacadesRejectNativeHandleWithoutReplacingItsFailure) {
    lemo::execution::PlanningHeapHost host;
    const auto original = std::make_exception_ptr(std::runtime_error("native facade boundary"));
    PlanningFailureHandle handle;
    host.invoke([&](lemo::execution::PlanningOwnerAccess &access) {
        handle = PlanningFailure::export_handle(access, PlanningFailure::capture(access, original));
    });
    host.collect();
    const auto identity = handle.identity();
    EXPECT_FALSE(handle.snapshot());
    host.invoke([&](lemo::execution::PlanningOwnerAccess &access) {
        for (const bool internal : {false, true}) {
            try {
                if (internal) { (void)CatalystInternalError(handle); }
                else { (void)AnalysisException(handle); }
                FAIL() << "expected missing structured-fields refusal";
            } catch (const std::logic_error &error) {
                EXPECT_EQ(std::string(error.what()), "structured planning failure facade requires structured fields");
            }
            EXPECT_EQ(handle.identity(), identity);
            const auto retained = PlanningFailure::import_handle(access, handle);
            EXPECT_TRUE(retained->matches_native_exception(original));
        }
    });
    std::exception_ptr replayed;
    try { handle.rethrow(); }
    catch (const std::runtime_error &error) {
        EXPECT_EQ(std::string(error.what()), "native facade boundary");
        replayed = std::current_exception();
    }
    EXPECT_EQ(replayed, original);
    handle = {};
    host.collect();
}

TEST(PlanningFailureValue, RejectUnknownTypes) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &access) {
        reject_unknown_types();
    });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
