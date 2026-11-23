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
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
class Parameter : public UnevaluableExpression<LeafExpression> {
public:
    virtual std::string name() const = 0;
    bool resolved() const final { return false; }
    duckdb::LogicalType data_type() const final { throw std::logic_error("unbound parameter dataType: " + name()); }
    bool nullable() const final { throw std::logic_error("unbound parameter nullable: " + name()); }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PARAMETER}; }
private:
    Parameter() = default;
    friend class NamedParameter;
    friend class PosParameter;
};
class NamedParameter final : public Parameter {
public:
    explicit NamedParameter(std::string name) : name_(std::move(name)) {}
    std::string name() const override { return name_; }
    std::string node_name() const override { return "NamedParameter"; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override { return quote_json(name_); }
    JsonFields json_fields() const override { return {{"name", quote_json(name_)}}; }
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &e) const override { return name_ == static_cast<const NamedParameter &>(e).name_; }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name_); }
private:
    const std::string name_;
};
class PosParameter final : public Parameter {
public:
    explicit PosParameter(int32_t pos) : pos_(pos) {}
    int32_t pos() const { return pos_; }
    std::string name() const override { return "_" + std::to_string(pos_); }
    std::string node_name() const override { return "PosParameter"; }
    std::string arg_string(size_t) const override { return std::to_string(pos_); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"pos", std::to_string(pos_)}}; }
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &e) const override { return pos_ == static_cast<const PosParameter &>(e).pos_; }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(pos_); }
private:
    const int32_t pos_;
};
} // namespace cspark::catalyst
