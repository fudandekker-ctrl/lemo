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
#include "cspark/catalyst/expressions/expression.hpp"
#include <unordered_set>
namespace cspark::catalyst {
struct ExpressionHash {
    size_t operator()(const Expression::Ptr &e) const { return e->hash_code(); }
    size_t operator()(const cppgc::Member<const Expression> &e) const {
        auto access = execution::CurrentAccess::get(); return (*this)(access.local(e));
    }
};
struct StructuralExpressionEquals {
    bool operator()(const Expression::Ptr &a, const Expression::Ptr &b) const { return a->fast_equals(*b); }
    bool operator()(const cppgc::Member<const Expression> &a, const cppgc::Member<const Expression> &b) const {
        auto access = execution::CurrentAccess::get(); return (*this)(access.local(a), access.local(b));
    }
};
template<> struct PlanningNativePolicy<ExpressionHash> : std::true_type {};
template<> struct PlanningNativePolicy<StructuralExpressionEquals> : std::true_type {};
class ExpressionSet;
class ExpressionSetStored {
    using Member = cppgc::Member<const Expression>;
    using Index = std::unordered_set<Member, ExpressionHash, StructuralExpressionEquals>;
    friend class ExpressionSet;
public:
    ExpressionSetStored() noexcept : fields_(std::tuple<Index, std::vector<Member>>{}) {}
    ExpressionSetStored(const ExpressionSetStored &) = default;
    ExpressionSetStored(ExpressionSetStored &&) noexcept = default;
    ExpressionSetStored &operator=(ExpressionSetStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Index, std::vector<Member>> fields_;
};
template<> struct PlanningFieldTraits<ExpressionSetStored> {
    static constexpr bool allowed = true, graph_free = false;
    static void trace(cppgc::Visitor *visitor, const ExpressionSetStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ExpressionSetStored &value) { value.pin_into(access); }
};
class ExpressionSet {
public:
    ExpressionSet();
    explicit ExpressionSet(std::vector<Expression::Ptr>);
    bool contains(const Expression::Ptr &) const;
    size_t size() const;
    bool empty() const { return size() == 0; }
    std::vector<Expression::Ptr> iterator() const;
    ExpressionSet added(Expression::Ptr) const;
    ExpressionSet removed(const Expression::Ptr &) const;
    ExpressionSet concat(const std::vector<Expression::Ptr> &) const;
    ExpressionSet difference(const std::vector<Expression::Ptr> &) const;
    ExpressionSet filter(const std::function<bool(const Expression::Ptr &)> &) const;
    ExpressionSet filter_not(const std::function<bool(const Expression::Ptr &)> &) const;
    ExpressionSet map(const std::function<Expression::Ptr(const Expression::Ptr &)> &) const;
    ExpressionSet flat_map(const std::function<std::vector<Expression::Ptr>(const Expression::Ptr &)> &) const;
    bool operator==(const ExpressionSet &) const;
    size_t hash_code() const;
private:
    friend struct FieldRead<ExpressionSetStored>;
    friend struct FieldCodec<ExpressionSet>;
    explicit ExpressionSet(FrameLocal<ExpressionSetStored> value) : local_(std::move(value)) {}
    static ExpressionSet from_stored(ExpressionSetStored);
    static void add(PlanningOwnerAccess &, ExpressionSetStored &, const Expression::Ptr &);
    static void remove(PlanningOwnerAccess &, ExpressionSetStored &, const Expression::Ptr &);
    const ExpressionSetStored &state(PlanningOwnerAccess &access) const {
        const auto &stored = local_.checked(access); stored.pin_into(access); return stored;
    }
    FrameLocal<ExpressionSetStored> local_;
};
template<> struct FieldRead<ExpressionSetStored> {
    using Local = ExpressionSet;
    static Local read(PlanningOwnerAccess &access, const ExpressionSetStored &value) {
        return ExpressionSet(FrameLocal<ExpressionSetStored>::load(access, value));
    }
};
template<> struct FieldCodec<ExpressionSet> {
    using Stored = ExpressionSetStored;
    static Stored store(PlanningOwnerAccess &access, ExpressionSet value) { return std::move(value.local_).for_fields(access); }
};
} // namespace cspark::catalyst
