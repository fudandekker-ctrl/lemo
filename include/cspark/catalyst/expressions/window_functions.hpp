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
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
namespace cspark::catalyst {
// C++ mixins preserve Spark's window-function classification without a second
// Expression base. Concrete nodes also inherit Expression/AggregateFunction;
// their types, native callable and calculation state belong to DuckDB.
class WindowFunction {
public:
    virtual ~WindowFunction() = default;
    virtual std::shared_ptr<const WindowFrame> frame() const { return std::make_shared<UnspecifiedFrame>(); }
};
class OffsetWindowFunction : public virtual WindowFunction {
public:
    virtual const Expression::Ptr &input() const = 0;
    virtual const Expression::Ptr &offset() const = 0;
    virtual const Expression::Ptr &default_value() const = 0;
    virtual bool ignore_nulls() const = 0;
    std::shared_ptr<const SpecifiedWindowFrame> fake_frame() const {
        return std::make_shared<SpecifiedWindowFrame>(RowFrame, offset(), offset());
    }
};
class FrameLessOffsetWindowFunction : public OffsetWindowFunction {
public:
    std::shared_ptr<const WindowFrame> frame() const override { return fake_frame(); }
};
class AggregateWindowFunction : public virtual WindowFunction {
public:
    std::shared_ptr<const WindowFrame> frame() const override {
        return std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<CurrentRow>());
    }
};
// windowExpressions.scala:637–647. The driver-created attribute is captured
// per object, so copies/restored descriptors can preserve the same ExprId.
class SizeBasedWindowFunction : public virtual AggregateWindowFunction {
public:
    static const AttributePtr &default_partition_size() {
        static const AttributePtr value = std::make_shared<AttributeReference>(
            "window__partition__size", duckdb::LogicalType::INTEGER, false);
        return value;
    }
    const AttributePtr &n() const { return n_; }
protected:
    explicit SizeBasedWindowFunction(AttributePtr n = default_partition_size()) : n_(std::move(n)) {
        if (!n_) throw std::invalid_argument("SizeBasedWindowFunction requires partition-size attribute");
    }
private:
    const AttributePtr n_;
};
class RankLike : public virtual AggregateWindowFunction {
public:
    virtual std::shared_ptr<const RankLike> with_order(const Expression::Children &) const = 0;
};
enum class WindowFunctionType { SQL, Python };
inline WindowFunctionType window_function_type(const Expression::Ptr &expression) {
    // PythonFuncExpression/window pandas UDF descriptors have not been ported.
    // Do not silently classify an unknown Python family as a native SQL function.
    if (expression->tree_pattern_bits().contains_pattern(TreePattern::PYTHON_UDF))
        throw std::logic_error("Python window function classification is not supported");
    return WindowFunctionType::SQL;
}
} // namespace cspark::catalyst
