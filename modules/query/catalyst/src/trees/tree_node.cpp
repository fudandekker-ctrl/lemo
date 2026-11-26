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
#include "lemo/catalyst/trees/tree_node.hpp"
#include <sstream>

namespace lemo::catalyst {
namespace {

// StringUtils.PlanStringConcat adapted to an ostream sink. It counts the
// complete rendering while retaining only the configured prefix.
class PlanStringBuffer : public std::streambuf {
public:
    explicit PlanStringBuffer(size_t maximum);
    std::string result() const;
protected:
    std::streamsize xsputn(const char *text, std::streamsize count) override;
    int overflow(int c) override;
private:
    size_t capacity_, length_ = 0;
    std::string prefix_;
};


PlanStringBuffer::PlanStringBuffer(size_t maximum) : capacity_(maximum > 30 ? maximum - 30 : 0) {}

std::string PlanStringBuffer::result() const {
    if (length_ < capacity_) return prefix_;
    return prefix_ + (capacity_ ? "... " + std::to_string(length_ - capacity_) + " more characters" :
        "Truncated plan of " + std::to_string(length_) + " characters");
}

std::streamsize PlanStringBuffer::xsputn(const char *text, std::streamsize count) {
    if (count <= 0) return count;
    const auto available = capacity_ - prefix_.size();
    prefix_.append(text, std::min(available, static_cast<size_t>(count)));
    constexpr size_t limit = static_cast<size_t>(std::numeric_limits<int32_t>::max()) - 15;
    length_ = std::min(limit, length_ + std::min(limit, static_cast<size_t>(count)));
    return count;
}

int PlanStringBuffer::overflow(int c) {
    if (c == traits_type::eof()) return traits_type::not_eof(c);
    const char value = static_cast<char>(c);
    xsputn(&value, 1);
    return c;
}

} // namespace

std::string AnyTreeNode::as_code() const { return node_name() + "(" + code_arguments() + ")"; }

std::string AnyTreeNode::tree_string(bool verbose, bool suffix, size_t max_fields,
                                    bool print_node_id, size_t maximum_length) const {
    PlanStringBuffer buffer(maximum_length);
    std::ostream output(&buffer);
    std::vector<bool> last;
    generate_tree_string(0, last, output, verbose, suffix, max_fields, print_node_id);
    return buffer.result();
}

std::string AnyTreeNode::numbered_tree_string() const {
    std::istringstream input(tree_string());
    std::ostringstream output;
    std::string line;
    size_t index = 0;
    while (std::getline(input, line)) {
        if (index) output << '\n';
        if (index < 10) output << '0';
        output << index++ << ' ' << line;
    }
    return output.str();
}

AnyTreeNode::AnyPtr AnyTreeNode::node_numbered(int64_t number) const {
    if (number < 0) return {};
    if (number == 0) return any_self();
    --number;
    const auto find = [&](const auto &self, const AnyPtr &node) -> AnyPtr {
        if (number == 0) return node;
        --number;
        for (const auto &child : node->inner_children()) if (auto found = self(self, child)) return found;
        for (const auto &child : node->display_children()) if (auto found = self(self, child)) return found;
        return {};
    };
    for (const auto &child : inner_children()) if (auto found = find(find, child)) return found;
    for (const auto &child : display_children()) if (auto found = find(find, child)) return found;
    return {};
}

std::string AnyTreeNode::to_json() const {
    std::string output = "[";
    const auto visit = [&](const auto &self, const AnyTreeNode &node) -> void {
        if (output.size() > 1) output += ',';
        const auto children = node.display_children();
        output += "{\"class\":" + quote_json(node.class_name()) + ",\"num-children\":" + std::to_string(children.size());
        for (const auto &field : node.json_fields()) output += ',' + quote_json(field.first) + ':' + field.second;
        output += '}';
        for (const auto &child : children) self(self, *child);
    };
    visit(visit, *this);
    return output + ']';
}

std::string AnyTreeNode::pretty_json() const {
    std::string output;
    size_t depth = 0;
    bool quoted = false, escaped = false;
    const auto newline = [&] { output += '\n'; output.append(depth * 2, ' '); };
    for (char c : to_json()) {
        if (quoted) {
            output += c;
            if (escaped) escaped = false;
            else if (c == '\\') escaped = true;
            else if (c == '"') quoted = false;
        } else if (c == '"') { quoted = true; output += c; }
        else if (c == '[' || c == '{') { output += c; ++depth; newline(); }
        else if (c == ']' || c == '}') { --depth; newline(); output += c; }
        else if (c == ',') { output += c; newline(); }
        else if (c == ':') output += ": ";
        else output += c;
    }
    return output;
}

std::string AnyTreeNode::quote_json(const std::string &text) {
    constexpr char hex[] = "0123456789abcdef";
    std::string output = "\"";
    for (unsigned char c : text) {
        if (c == '\\' || c == '"') { output += '\\'; output += static_cast<char>(c); }
        else if (c < 0x20) { output += "\\u00"; output += hex[c >> 4]; output += hex[c & 15]; }
        else output += static_cast<char>(c);
    }
    return output + '"';
}

void AnyTreeNode::generate_tree_string(size_t depth, std::vector<bool> &last, std::ostream &output,
                                       bool verbose, bool suffix, size_t fields, bool print_id) const {
    if (depth) {
        for (size_t index = 0; index + 1 < last.size(); ++index) output << (last[index] ? "   " : ":  ");
        output << (last.back() ? "+- " : ":- ");
    }
    output << (verbose ? (suffix ? verbose_string_with_suffix(fields) : verbose_string(fields)) :
        print_id ? simple_string_with_node_id() : simple_string(fields)) << '\n';
    const auto children = display_children();
    const auto inner = inner_children();
    for (size_t index = 0; index < inner.size(); ++index) {
        last.push_back(children.empty()); last.push_back(index + 1 == inner.size());
        inner[index]->generate_tree_string(depth + 2, last, output, verbose, suffix, fields, print_id);
        last.pop_back(); last.pop_back();
    }
    for (size_t index = 0; index < children.size(); ++index) {
        last.push_back(index + 1 == children.size());
        children[index]->generate_tree_string(depth + 1, last, output, verbose, suffix, fields, print_id);
        last.pop_back();
    }
}

} // namespace lemo::catalyst
