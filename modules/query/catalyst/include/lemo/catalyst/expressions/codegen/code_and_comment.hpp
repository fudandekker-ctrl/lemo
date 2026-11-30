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

// Spark 4.0.1 CodeGenerator.scala CodeAndComment; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Code metadata, not an evaluator.
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace lemo::catalyst::codegen {
class CodeAndComment {
public:
    // Java Strings contain UTF-16 code units, including unpaired surrogates.
    // Null text and null comment-map references are distinct from empty values.
    using Text = std::optional<std::u16string>;
    using CommentMap = std::map<Text, Text>;
    using Comments = std::shared_ptr<CommentMap>;
    using CommentView = std::shared_ptr<const CommentMap>;
    using Ptr = std::shared_ptr<const CodeAndComment>;
    CodeAndComment(Text body, Comments comment) noexcept
        : body_(std::move(body)), comment_(std::move(comment)) {}
    virtual ~CodeAndComment() = default;
    virtual const Text &body() const { return body_; }
    virtual CommentView comment() const { return comment_; }
    virtual bool equals(const CodeAndComment &other) const { return body() == other.body(); }
    // Typed native observations implement the source's type-test default.
    // No std::any/void* payload erasure or generic AnyRef representation is added.
    template<class T, std::enable_if_t<!std::is_pointer_v<T>, int> = 0> bool equals(const T &other) const {
        if constexpr (std::is_base_of_v<CodeAndComment, T>) {
            return equals(static_cast<const CodeAndComment &>(other));
        } else if constexpr (std::is_polymorphic_v<T>) {
            const auto *code = dynamic_cast<const CodeAndComment *>(&other);
            return code && equals(*code);
        } else {
            return false;
        }
    }
    template<class T> bool equals(T *other) const {
        if constexpr (std::is_void_v<T> || std::is_function_v<T>) return false;
        else return other && equals(*other);
    }
    template<class T> bool equals(const std::shared_ptr<T> &other) const { return equals(other.get()); }
    template<class T> bool equals(const std::reference_wrapper<T> &other) const { return equals(other.get()); }
    bool equals(std::nullptr_t) const { return false; }
    virtual int32_t hash_code() const {
        const auto &text = body();
        if (!text) throw std::logic_error("CodeAndComment.hashCode requires non-null body");
        // Java 17 String API's UTF-16 polynomial; unsigned arithmetic makes
        // the specified 32-bit wrap explicit, without signed C++ overflow.
        uint32_t hash = 0;
        for (char16_t unit : *text) hash = hash * 31u + static_cast<uint32_t>(unit);
        if (hash <= static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) return static_cast<int32_t>(hash);
        return static_cast<int32_t>(static_cast<int64_t>(hash) - (int64_t(1) << 32));
    }
private:
    const Text body_;
    const Comments comment_;
};
} // namespace lemo::catalyst::codegen
