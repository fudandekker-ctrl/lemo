#pragma once
#include "gtest_runner.hpp"
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <cstdlib>
#include <unistd.h>
namespace lemo::test {
class FoundationFiles : public testing::Test {
protected:
    std::filesystem::path root;
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() / "lemo-foundation-ut-XXXXXX").string();
        const auto *made = mkdtemp(pattern.data()); ASSERT_NE(made, nullptr); root = made;
    }
    void TearDown() override { if (!HasFailure()) std::filesystem::remove_all(root); }
    static void write(const std::filesystem::path &path, const std::string &bytes) {
        std::ofstream out(path, std::ios::binary); out.write(bytes.data(), bytes.size()); ASSERT_TRUE(out.good());
    }
    static std::string read(const std::filesystem::path &path) {
        std::ifstream in(path, std::ios::binary); return {(std::istreambuf_iterator<char>(in)), {}};
    }
};
class FoundationEnvironment {
    std::map<std::string, std::optional<std::string>> saved_;
public:
    void set(const std::string &name, const char *value) {
        if (!saved_.count(name)) { const auto *old = getenv(name.c_str()); saved_[name] = old ? std::optional<std::string>(old) : std::nullopt; }
        if (value) setenv(name.c_str(), value, 1); else unsetenv(name.c_str());
    }
    ~FoundationEnvironment() {
        for (const auto &[name, value] : saved_) if (value) setenv(name.c_str(), value->c_str(), 1); else unsetenv(name.c_str());
    }
};
}
