#pragma once
#include "gtest_runner.hpp"
#include <filesystem>
#include <fstream>
#include <optional>
#include <map>
#include <unistd.h>
namespace lemo::storage_test {
namespace fs = std::filesystem;
class Environment {
    std::map<std::string,std::optional<std::string>> saved_;
public:
    void set(const std::string &key, std::optional<std::string> value) {
        if (!saved_.count(key)) {
            const auto prior = std::getenv(key.c_str());
            saved_[key] = prior ? std::optional<std::string>{prior} : std::nullopt;
        }
        if (value) ::setenv(key.c_str(),value->c_str(),1); else ::unsetenv(key.c_str());
    }
    ~Environment() {
        for (const auto &entry : saved_) {
            if (entry.second) ::setenv(entry.first.c_str(),entry.second->c_str(),1);
            else ::unsetenv(entry.first.c_str());
        }
    }
};
class Directory : public testing::Test {
protected:
    fs::path root_;
    Environment environment_;
    void SetUp() override {
        auto name = (fs::temp_directory_path()/"lemo-storage-ut-XXXXXX").string();
        const auto created = mkdtemp(name.data());
        ASSERT_NE(created,nullptr);
        root_ = created;
    }
    void TearDown() override {
        if (!root_.empty() && !HasFailure()) { std::error_code error; fs::remove_all(root_,error); }
    }
    static void write(const fs::path &path,const std::string &bytes) {
        std::ofstream out(path,std::ios::binary);out.write(bytes.data(),bytes.size());
        if (!out) throw std::runtime_error("storage fixture write failed");
    }
    static std::string read(const fs::path &path) {
        std::ifstream in(path,std::ios::binary);
        return {std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
    }
};
}
