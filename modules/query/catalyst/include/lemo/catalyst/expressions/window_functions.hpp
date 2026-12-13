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
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::catalyst {
// C++ mixins preserve Spark's window-function classification without a second
// Expression base. Concrete nodes also inherit Expression/AggregateFunction;
// their types, native callable and calculation state belong to DuckDB.
class WindowFunction : public cppgc::GarbageCollectedMixin {
public:
    virtual ~WindowFunction() = default;
    virtual bool keeps_arguments_in_frame() const { return false; }
    virtual PlanningBorrow<const WindowFrame> frame() const {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<UnspecifiedFrame>::make(access);
    }
    void Trace(cppgc::Visitor *) const override {}
};
class OffsetWindowFunction : public virtual WindowFunction {
public:
    virtual Expression::Ptr input() const = 0;
    virtual Expression::Ptr offset() const = 0;
    virtual Expression::Ptr default_value() const = 0;
    virtual bool ignore_nulls() const = 0;
    PlanningBorrow<const SpecifiedWindowFrame> fake_frame() const {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<SpecifiedWindowFrame>::make(access, RowFrame, offset(), offset());
    }
};
class FrameLessOffsetWindowFunction : public OffsetWindowFunction {
public:
    PlanningBorrow<const WindowFrame> frame() const override { return fake_frame(); }
};
class AggregateWindowFunction : public virtual WindowFunction {
public:
    PlanningBorrow<const WindowFrame> frame() const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<SpecifiedWindowFrame>::make(access, RowFrame,
            NodeFactory<UnboundedPreceding>::make(access), NodeFactory<CurrentRow>::make(access));
    }
};
// Partition-size identity is per Host, never a cross-heap static managed pointer.
class SizeBasedWindowFunction : public virtual AggregateWindowFunction {
public:
    static AttributePtr default_partition_size() {
        auto access = execution::CurrentAccess::get();
        return access.host_service<AttributeReference>("lemo.catalyst.SizeBasedWindowFunction.partition_size", [](PlanningOwnerAccess &owner) {
            return NodeFactory<AttributeReference>::make(owner, "window__partition__size", duckdb::LogicalType(duckdb::LogicalType::INTEGER), false);
        });
    }
    AttributePtr n() const { auto access = execution::CurrentAccess::get(); return access.local(size_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { AggregateWindowFunction::Trace(v); size_.Trace(v); }
protected:
    using PreparedPartitionSize = PlanningFields<cppgc::Member<const Attribute>>;
    static PreparedPartitionSize prepare_partition_size(PlanningOwnerAccess &access, AttributePtr n = default_partition_size()) {
        if (!n) throw std::invalid_argument("SizeBasedWindowFunction requires partition-size attribute");
        return PreparedPartitionSize(std::make_tuple(access.member(n)));
    }
    explicit SizeBasedWindowFunction(PreparedPartitionSize &&size) noexcept : size_(std::move(size)) {}
private:
    const PreparedPartitionSize size_;
};
class RankLike : public virtual AggregateWindowFunction {
public:
    virtual PlanningBorrow<const RankLike> with_order(const Expression::Children &) const = 0;
};
enum class WindowFunctionType { SQL, Python };
inline WindowFunctionType window_function_type(const Expression::Ptr &expression) {
    // PythonFuncExpression/window pandas UDF descriptors have not been ported.
    // Do not silently classify an unknown Python family as a native SQL function.
    if (expression->tree_pattern_bits().contains_pattern(TreePattern::PYTHON_UDF))
        throw std::logic_error("Python window function classification is not supported");
    return WindowFunctionType::SQL;
}
} // namespace lemo::catalyst
