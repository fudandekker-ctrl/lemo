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
#pragma once
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/column_resolution_helper.hpp"
#include "lemo/catalyst/analysis/collation_rules_runner.hpp"
#include "lemo/catalyst/analysis/collation_type_casts.hpp"
#include "lemo/catalyst/analysis/apply_default_collation_to_string_type.hpp"
#include "lemo/catalyst/analysis/up_cast_resolution.hpp"
#include "lemo/catalyst/analysis/implicit_type_coercion.hpp"
#include "lemo/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/in_type_coercion.hpp"
#include "lemo/catalyst/analysis/function_argument_type_coercion.hpp"
#include "lemo/catalyst/analysis/concat_type_coercion.hpp"
#include "lemo/catalyst/analysis/conditional_type_coercion.hpp"
#include "lemo/catalyst/analysis/stack_type_coercion.hpp"
#include "lemo/catalyst/analysis/division_type_coercion.hpp"
#include "lemo/catalyst/analysis/integral_division_type_coercion.hpp"
#include "lemo/catalyst/analysis/window_frame_type_coercion.hpp"
#include "lemo/catalyst/analysis/string_literal_type_coercion.hpp"
#include "lemo/catalyst/analysis/inline_table_backend.hpp"
#include "lemo/catalyst/analysis/resolve_union.hpp"
#include "lemo/catalyst/analysis/unpivot_coercion.hpp"
#include "lemo/catalyst/analysis/widen_set_operation_types.hpp"
namespace lemo::catalyst {
class RelationResolution;
class FunctionResolution;
// Query-owned native capabilities for the original Analyzer. This is neither a
// replacement Analyzer nor a caller-supplied list of stages/rules. The adapter
// verifier proves the supported input domain before and after every original
// fixed-point execution, independently of optional rule/test validation flags.
class AnalyzerResolutionServices final : public execution::PlanningHeapObject {
public:
    struct Arguments {
    ColumnResolutionSettings columns;
    PlanningBorrow<const RelationResolution> relations;
    PlanningBorrow<const FunctionResolution> functions;
    PlanningBorrow<const CollationRulesRunner> collation;
    PlanningBorrow<const ApplyDefaultCollationToStringType> default_collation;
    PlanningBorrow<const CollationTypeCasts> collation_type_casts;
    CastSupport::CastFactory cast;
    PlanningBorrow<const ImplicitTypeCoercion> implicit_casts;
    PlanningBorrow<const StringPromotionTypeCoercion> string_promotion;
    PlanningBorrow<const AnsiStringPromotionTypeCoercion> ansi_string_promotion;
    PlanningClosure<void(const LogicalPlan::Ptr &)> validate_read_plan;
    // Existing source helpers outside the initial read domain are optional.
    // Supplying one installs its real rule at the original relative position;
    // absence is legal only while the mandatory verifier excludes that domain.
    PlanningBorrow<const UpCastResolution> up_cast;
    PlanningBorrow<const InlineTableTypeCoercion> inline_table_types;
    PlanningBorrow<const InlineTableEvaluator> inline_table_evaluator;
    ResolveUnion::BindNamedStruct named_struct;
    UnpivotCoercion::FindWiderType unpivot_type;
    WidenSetOperationTypes::FindWiderType set_operation_type;
    PlanningBorrow<const InTypeCoercion> in;
    PlanningBorrow<const FunctionArgumentTypeCoercion> function_arguments;
    PlanningBorrow<const ConcatTypeCoercion> concat;
    PlanningBorrow<const CaseWhenTypeCoercion> case_when;
    PlanningBorrow<const IfTypeCoercion> if_expression;
    PlanningBorrow<const StackTypeCoercion> stack;
    PlanningBorrow<const DivisionTypeCoercion> division;
    PlanningBorrow<const IntegralDivisionTypeCoercion> integral_division;
    PlanningBorrow<const WindowFrameTypeCoercion> window_frame;
    PlanningBorrow<const StringLiteralTypeCoercion> string_literal;
    PlanningClosure<Expression::Ptr(Expression::Ptr)> snapshot_clock;
    };
private:
    using S0 = typename FieldCodec<decltype(Arguments::columns)>::Stored;
    using S1 = typename FieldCodec<decltype(Arguments::relations)>::Stored;
    using S2 = typename FieldCodec<decltype(Arguments::functions)>::Stored;
    using S3 = typename FieldCodec<decltype(Arguments::collation)>::Stored;
    using S4 = typename FieldCodec<decltype(Arguments::default_collation)>::Stored;
    using S5 = typename FieldCodec<decltype(Arguments::collation_type_casts)>::Stored;
    using S6 = typename FieldCodec<decltype(Arguments::cast)>::Stored;
    using S7 = typename FieldCodec<decltype(Arguments::implicit_casts)>::Stored;
    using S8 = typename FieldCodec<decltype(Arguments::string_promotion)>::Stored;
    using S9 = typename FieldCodec<decltype(Arguments::ansi_string_promotion)>::Stored;
    using S10 = typename FieldCodec<decltype(Arguments::validate_read_plan)>::Stored;
    using S11 = typename FieldCodec<decltype(Arguments::up_cast)>::Stored;
    using S12 = typename FieldCodec<decltype(Arguments::inline_table_types)>::Stored;
    using S13 = typename FieldCodec<decltype(Arguments::inline_table_evaluator)>::Stored;
    using S14 = typename FieldCodec<decltype(Arguments::named_struct)>::Stored;
    using S15 = typename FieldCodec<decltype(Arguments::unpivot_type)>::Stored;
    using S16 = typename FieldCodec<decltype(Arguments::set_operation_type)>::Stored;
    using S17 = typename FieldCodec<decltype(Arguments::in)>::Stored;
    using S18 = typename FieldCodec<decltype(Arguments::function_arguments)>::Stored;
    using S19 = typename FieldCodec<decltype(Arguments::concat)>::Stored;
    using S20 = typename FieldCodec<decltype(Arguments::case_when)>::Stored;
    using S21 = typename FieldCodec<decltype(Arguments::if_expression)>::Stored;
    using S22 = typename FieldCodec<decltype(Arguments::stack)>::Stored;
    using S23 = typename FieldCodec<decltype(Arguments::division)>::Stored;
    using S24 = typename FieldCodec<decltype(Arguments::integral_division)>::Stored;
    using S25 = typename FieldCodec<decltype(Arguments::window_frame)>::Stored;
    using S26 = typename FieldCodec<decltype(Arguments::string_literal)>::Stored;
    using S27 = typename FieldCodec<decltype(Arguments::snapshot_clock)>::Stored;
    struct GCArgs { std::tuple<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11, S12, S13, S14, S15, S16, S17, S18, S19, S20, S21, S22, S23, S24, S25, S26, S27> fields; };
    friend struct NodeFactory<AnalyzerResolutionServices>;
    static GCArgs prepare(PlanningOwnerAccess &access, Arguments args) {
        return {{FieldCodec<decltype(Arguments::columns)>::store(access, std::move(args.columns)),
            FieldCodec<decltype(Arguments::relations)>::store(access, std::move(args.relations)),
            FieldCodec<decltype(Arguments::functions)>::store(access, std::move(args.functions)),
            FieldCodec<decltype(Arguments::collation)>::store(access, std::move(args.collation)),
            FieldCodec<decltype(Arguments::default_collation)>::store(access, std::move(args.default_collation)),
            FieldCodec<decltype(Arguments::collation_type_casts)>::store(access, std::move(args.collation_type_casts)),
            FieldCodec<decltype(Arguments::cast)>::store(access, std::move(args.cast)),
            FieldCodec<decltype(Arguments::implicit_casts)>::store(access, std::move(args.implicit_casts)),
            FieldCodec<decltype(Arguments::string_promotion)>::store(access, std::move(args.string_promotion)),
            FieldCodec<decltype(Arguments::ansi_string_promotion)>::store(access, std::move(args.ansi_string_promotion)),
            FieldCodec<decltype(Arguments::validate_read_plan)>::store(access, std::move(args.validate_read_plan)),
            FieldCodec<decltype(Arguments::up_cast)>::store(access, std::move(args.up_cast)),
            FieldCodec<decltype(Arguments::inline_table_types)>::store(access, std::move(args.inline_table_types)),
            FieldCodec<decltype(Arguments::inline_table_evaluator)>::store(access, std::move(args.inline_table_evaluator)),
            FieldCodec<decltype(Arguments::named_struct)>::store(access, std::move(args.named_struct)),
            FieldCodec<decltype(Arguments::unpivot_type)>::store(access, std::move(args.unpivot_type)),
            FieldCodec<decltype(Arguments::set_operation_type)>::store(access, std::move(args.set_operation_type)),
            FieldCodec<decltype(Arguments::in)>::store(access, std::move(args.in)),
            FieldCodec<decltype(Arguments::function_arguments)>::store(access, std::move(args.function_arguments)),
            FieldCodec<decltype(Arguments::concat)>::store(access, std::move(args.concat)),
            FieldCodec<decltype(Arguments::case_when)>::store(access, std::move(args.case_when)),
            FieldCodec<decltype(Arguments::if_expression)>::store(access, std::move(args.if_expression)),
            FieldCodec<decltype(Arguments::stack)>::store(access, std::move(args.stack)),
            FieldCodec<decltype(Arguments::division)>::store(access, std::move(args.division)),
            FieldCodec<decltype(Arguments::integral_division)>::store(access, std::move(args.integral_division)),
            FieldCodec<decltype(Arguments::window_frame)>::store(access, std::move(args.window_frame)),
            FieldCodec<decltype(Arguments::string_literal)>::store(access, std::move(args.string_literal)),
            FieldCodec<decltype(Arguments::snapshot_clock)>::store(access, args.snapshot_clock)}};
    }
public:
    AnalyzerResolutionServices(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    // Read the requested existing dependency group in this owner frame.
    decltype(Arguments::ansi_string_promotion) ansi_string_promotion() const {
        auto access = CurrentAccess::get();
        return FieldRead<S9>::read(access, fields_.get<9>());
    }
    decltype(Arguments::case_when) case_when() const {
        auto access = CurrentAccess::get();
        return FieldRead<S20>::read(access, fields_.get<20>());
    }
    decltype(Arguments::cast) cast() const {
        auto access = CurrentAccess::get();
        return FieldRead<S6>::read(access, fields_.get<6>());
    }
    decltype(Arguments::collation) collation() const {
        auto access = CurrentAccess::get();
        return FieldRead<S3>::read(access, fields_.get<3>());
    }
    decltype(Arguments::collation_type_casts) collation_type_casts() const {
        auto access = CurrentAccess::get();
        return FieldRead<S5>::read(access, fields_.get<5>());
    }
    decltype(Arguments::columns) columns() const {
        auto access = CurrentAccess::get();
        return FieldRead<S0>::read(access, fields_.get<0>());
    }
    decltype(Arguments::concat) concat() const {
        auto access = CurrentAccess::get();
        return FieldRead<S19>::read(access, fields_.get<19>());
    }
    decltype(Arguments::default_collation) default_collation() const {
        auto access = CurrentAccess::get();
        return FieldRead<S4>::read(access, fields_.get<4>());
    }
    decltype(Arguments::division) division() const {
        auto access = CurrentAccess::get();
        return FieldRead<S23>::read(access, fields_.get<23>());
    }
    decltype(Arguments::function_arguments) function_arguments() const {
        auto access = CurrentAccess::get();
        return FieldRead<S18>::read(access, fields_.get<18>());
    }
    decltype(Arguments::functions) functions() const {
        auto access = CurrentAccess::get();
        return FieldRead<S2>::read(access, fields_.get<2>());
    }
    decltype(Arguments::if_expression) if_expression() const {
        auto access = CurrentAccess::get();
        return FieldRead<S21>::read(access, fields_.get<21>());
    }
    decltype(Arguments::implicit_casts) implicit_casts() const {
        auto access = CurrentAccess::get();
        return FieldRead<S7>::read(access, fields_.get<7>());
    }
    decltype(Arguments::in) in() const {
        auto access = CurrentAccess::get();
        return FieldRead<S17>::read(access, fields_.get<17>());
    }
    decltype(Arguments::inline_table_evaluator) inline_table_evaluator() const {
        auto access = CurrentAccess::get();
        return FieldRead<S13>::read(access, fields_.get<13>());
    }
    decltype(Arguments::inline_table_types) inline_table_types() const {
        auto access = CurrentAccess::get();
        return FieldRead<S12>::read(access, fields_.get<12>());
    }
    decltype(Arguments::integral_division) integral_division() const {
        auto access = CurrentAccess::get();
        return FieldRead<S24>::read(access, fields_.get<24>());
    }
    decltype(Arguments::named_struct) named_struct() const {
        auto access = CurrentAccess::get();
        return FieldRead<S14>::read(access, fields_.get<14>());
    }
    decltype(Arguments::relations) relations() const {
        auto access = CurrentAccess::get();
        return FieldRead<S1>::read(access, fields_.get<1>());
    }
    decltype(Arguments::set_operation_type) set_operation_type() const {
        auto access = CurrentAccess::get();
        return FieldRead<S16>::read(access, fields_.get<16>());
    }
    decltype(Arguments::snapshot_clock) snapshot_clock() const {
        auto access = CurrentAccess::get();
        return FieldRead<S27>::read(access, fields_.get<27>());
    }
    decltype(Arguments::stack) stack() const {
        auto access = CurrentAccess::get();
        return FieldRead<S22>::read(access, fields_.get<22>());
    }
    decltype(Arguments::string_literal) string_literal() const {
        auto access = CurrentAccess::get();
        return FieldRead<S26>::read(access, fields_.get<26>());
    }
    decltype(Arguments::string_promotion) string_promotion() const {
        auto access = CurrentAccess::get();
        return FieldRead<S8>::read(access, fields_.get<8>());
    }
    decltype(Arguments::unpivot_type) unpivot_type() const {
        auto access = CurrentAccess::get();
        return FieldRead<S15>::read(access, fields_.get<15>());
    }
    decltype(Arguments::up_cast) up_cast() const {
        auto access = CurrentAccess::get();
        return FieldRead<S11>::read(access, fields_.get<11>());
    }
    decltype(Arguments::validate_read_plan) validate_read_plan() const {
        auto access = CurrentAccess::get();
        return FieldRead<S10>::read(access, fields_.get<10>());
    }
    decltype(Arguments::window_frame) window_frame() const {
        auto access = CurrentAccess::get();
        return FieldRead<S25>::read(access, fields_.get<25>());
    }
    Arguments values() const {
        auto access = CurrentAccess::get();
        return {FieldRead<S0>::read(access, fields_.get<0>()),
            FieldRead<S1>::read(access, fields_.get<1>()),
            FieldRead<S2>::read(access, fields_.get<2>()),
            FieldRead<S3>::read(access, fields_.get<3>()),
            FieldRead<S4>::read(access, fields_.get<4>()),
            FieldRead<S5>::read(access, fields_.get<5>()),
            FieldRead<S6>::read(access, fields_.get<6>()),
            FieldRead<S7>::read(access, fields_.get<7>()),
            FieldRead<S8>::read(access, fields_.get<8>()),
            FieldRead<S9>::read(access, fields_.get<9>()),
            FieldRead<S10>::read(access, fields_.get<10>()),
            FieldRead<S11>::read(access, fields_.get<11>()),
            FieldRead<S12>::read(access, fields_.get<12>()),
            FieldRead<S13>::read(access, fields_.get<13>()),
            FieldRead<S14>::read(access, fields_.get<14>()),
            FieldRead<S15>::read(access, fields_.get<15>()),
            FieldRead<S16>::read(access, fields_.get<16>()),
            FieldRead<S17>::read(access, fields_.get<17>()),
            FieldRead<S18>::read(access, fields_.get<18>()),
            FieldRead<S19>::read(access, fields_.get<19>()),
            FieldRead<S20>::read(access, fields_.get<20>()),
            FieldRead<S21>::read(access, fields_.get<21>()),
            FieldRead<S22>::read(access, fields_.get<22>()),
            FieldRead<S23>::read(access, fields_.get<23>()),
            FieldRead<S24>::read(access, fields_.get<24>()),
            FieldRead<S25>::read(access, fields_.get<25>()),
            FieldRead<S26>::read(access, fields_.get<26>()),
            FieldRead<S27>::read(access, fields_.get<27>())};
    }
private:
    PlanningFields<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11, S12, S13, S14, S15, S16, S17, S18, S19, S20, S21, S22, S23, S24, S25, S26, S27> fields_;
};
} // namespace lemo::catalyst
