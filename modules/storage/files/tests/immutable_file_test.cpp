#include "gtest_runner.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <system_error>
#include <thread>
#include <sys/stat.h>
#include <unistd.h>

namespace fs = std::filesystem;
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
std::string read(const fs::path &path) {
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}
void write(const fs::path &path, const std::string &text) { std::ofstream(path, std::ios::binary) << text; }
void collision(const fs::path &source, const fs::path &target) {
    bool rejected = false;
    try { lemo::publish_local_file(source, target); }
    catch (const std::system_error &error) { rejected = error.code().value() == EEXIST; }
    require(rejected, "existing destination was not rejected");
}
}

static int run_contract() {
    fs::path root;
    try {
        auto pattern = (fs::temp_directory_path() / "lemo-immutable-XXXXXX").string();
        const auto created = mkdtemp(pattern.data());
        require(created != nullptr, "test directory creation failed");
        root = created;
        const auto source = root / "source", target = root / "published";
        std::string original(200000, 'a'); original[65536] = '\0';
        lemo::FingerprintStream stream;
        stream.append("a",1); stream.append(nullptr,0); stream.append("bc",2);
        const auto streamed=stream.finish();
        require(streamed.bytes==3 && streamed.sha256==lemo::fingerprint_bytes("abc").sha256,"incremental fingerprint mismatch");
        bool closed=false;try {stream.append("x",1);}catch(const std::exception &){closed=true;}
        require(closed,"finalized fingerprint accepted more bytes");
        lemo::FingerprintStream empty;
        require(empty.finish().sha256==lemo::fingerprint_bytes("").sha256,"empty stream fingerprint mismatch");
        write(source, "abc");
        require(lemo::fingerprint_local_file(source).sha256 ==
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "SHA-256 known vector mismatch");
        write(source, original);
        write(root / "segments", "leftabcRIGHT");
        const auto segment = lemo::fingerprint_local_segment(root / "segments", 4, 3);
        require(segment.bytes == 3 && segment.sha256 == lemo::fingerprint_bytes("abc").sha256,
            "segment fingerprint included neighboring blocks");
        require(lemo::fingerprint_local_segment(root / "segments", 12, 0).sha256 ==
            lemo::fingerprint_bytes("").sha256, "empty terminal segment fingerprint");
        for (const auto &bounds : {std::pair<uint64_t,uint64_t>{13,0}, {4,9}, {UINT64_MAX,2}}) {
            bool invalid = false;
            try { lemo::fingerprint_local_segment(root / "segments", bounds.first, bounds.second); }
            catch (const std::runtime_error &) { invalid = true; }
            require(invalid, "out-of-file segment fingerprint accepted");
        }
        lemo::PublicationTimings measured;
        const auto direct = lemo::publish_local_bytes(original, root / "direct", &measured);
        require(direct.bytes==original.size() && read(direct.path)==original, "byte publication changed binary payload");
        require(measured.file_sync_ns>0 && measured.directory_sync_ns>0, "byte publication omitted sync observations");
        bool byte_collision=false;
        try { lemo::publish_local_bytes("replacement", direct.path); } catch(const std::system_error &e) { byte_collision=e.code().value()==EEXIST; }
        require(byte_collision && read(direct.path)==original, "byte publication replaced immutable output");
        require(lemo::publish_local_bytes({},root/"direct-empty").bytes==0, "empty byte publication failed");
        const auto receipt = lemo::publish_local_file(source, target);
        require(receipt.path == target && receipt.bytes == original.size(), "incorrect receipt");
        require(read(target) == original, "copy lost bytes");
        const auto digest = lemo::fingerprint_local_file(target);
        require(digest.bytes == original.size() && digest.sha256 == lemo::fingerprint_local_file(source).sha256,
            "streaming binary hash mismatch");
        struct HashCancelled {};
        unsigned hash_checks = 0;
        bool hash_cancelled = false;
        try {
            lemo::fingerprint_local_file(target, [&] { if (++hash_checks == 3) throw HashCancelled{}; });
        } catch (const HashCancelled &) { hash_cancelled = true; }
        require(hash_cancelled && hash_checks == 3 && read(target) == original,
            "fingerprint did not propagate mid-stream cancellation without changing payload");
        hash_checks = 0;
        const auto checked_digest = lemo::fingerprint_local_file(target, [&] { ++hash_checks; });
        require(hash_checks >= 7 && checked_digest.bytes == digest.bytes && checked_digest.sha256 == digest.sha256,
            "cancellable fingerprint changed hash or skipped chunk checks");
        hash_cancelled = false;
        try {
            lemo::fingerprint_local_file(root / "absent", [] { throw HashCancelled{}; });
        } catch (const HashCancelled &) { hash_cancelled = true; }
        require(hash_cancelled, "fingerprint opened a path before checking cancellation");
        hash_checks = 0; hash_cancelled = false;
        try {
            lemo::fingerprint_local_segment(target, 1, original.size()-2,
                [&] { if (++hash_checks == 3) throw HashCancelled{}; });
        } catch (const HashCancelled &) { hash_cancelled = true; }
        require(hash_cancelled, "segment fingerprint ignored cancellation");
        struct stat status {};
        require(::stat(target.c_str(), &status) == 0 && (status.st_mode & 0222) == 0, "published file writable");
        write(source, "changed");
        require(read(target) == original, "publication aliases mutable source");
        collision(source, target);
        require(read(target) == original, "collision replaced bytes");
        fs::create_symlink(source, root / "link");
        collision(source, root / "link");
        require(read(source) == "changed" && fs::is_symlink(root / "link"), "symlink overwritten");
        fs::create_directory(root / "directory");
        collision(source, root / "directory");
        bool rejected = false;
        try { lemo::publish_local_file(root / "link", root / "bad"); }
        catch (const std::system_error &) { rejected = true; }
        require(rejected && !fs::exists(root / "bad"), "symlink source accepted");
        require(::mkfifo((root / "fifo").c_str(), 0600) == 0, "FIFO creation failed");
        rejected = false;
        try { lemo::publish_local_file(root / "fifo", root / "bad"); }
        catch (const std::invalid_argument &) { rejected = true; }
        require(rejected, "nonregular source accepted");
        write(root / "empty", "");
        require(lemo::publish_local_file(root / "empty", root / "empty-final").bytes == 0, "empty file failed");
        require(lemo::fingerprint_local_file(root / "empty-final").sha256 ==
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "empty digest mismatch");
        for (const auto &name : {"link", "fifo"}) {
            rejected = false;
            try { lemo::fingerprint_local_file(root / name); } catch (const std::runtime_error &) { rejected = true; }
            require(rejected, "fingerprint accepted symlink/FIFO");
        }
        std::atomic<int> ready{0};
        const auto contender = [&] {
            ++ready;
            while (ready.load() != 2) std::this_thread::yield();
            try { lemo::publish_local_file(source, root / "race"); return true; }
            catch (const std::system_error &error) {
                if (error.code().value() != EEXIST) throw;
                return false;
            }
        };
        auto a = std::async(std::launch::async, contender);
        auto b = std::async(std::launch::async, contender);
        const bool first = a.get(), second = b.get();
        require(first != second && read(root / "race") == "changed", "concurrent publication not exclusive");
        const auto private_file=root/"private", adopted=root/"adopted";
        write(private_file,original);
        struct stat before {}, after {};
        require(::stat(private_file.c_str(),&before)==0,"adoption fixture stat failed");
        const auto adopted_receipt=lemo::adopt_local_file(private_file,adopted);
        require(adopted_receipt.path==adopted && adopted_receipt.bytes==original.size() &&
            !fs::exists(private_file) && read(adopted)==original,"adoption lost ownership/bytes");
        require(::stat(adopted.c_str(),&after)==0 && after.st_dev==before.st_dev && after.st_ino==before.st_ino &&
            after.st_nlink==1 && (after.st_mode&0222)==0,"adoption copied or left writable aliases");
        write(private_file,"replacement");
        rejected=false;
        try{lemo::adopt_local_file(private_file,adopted);}catch(const std::system_error &e){rejected=e.code().value()==EEXIST;}
        require(rejected && read(private_file)=="replacement" && read(adopted)==original,"adoption replaced existing target");
        fs::create_hard_link(private_file,root/"private-alias");
        rejected=false;
        try{lemo::adopt_local_file(private_file,root/"shared-adoption");}catch(const std::invalid_argument &){rejected=true;}
        require(rejected && fs::exists(private_file) && !fs::exists(root/"shared-adoption"),"shared inode adopted");
        for(const auto &name:{"link","fifo","directory"}) {
            rejected=false;
            try{lemo::adopt_local_file(root/name,root/"bad-adoption");}catch(const std::exception &){rejected=true;}
            require(rejected && !fs::exists(root/"bad-adoption"),"unsafe adoption source accepted");
        }
        write(root/"empty-private","");
        require(lemo::adopt_local_file(root/"empty-private",root/"empty-adopted").bytes==0 &&
            !fs::exists(root/"empty-private"),"empty adoption failed");
        for (const auto &entry : fs::directory_iterator(root))
            require(entry.path().filename().string().rfind(".lemo-publish-", 0) != 0, "temporary file leaked");
        fs::remove_all(root);
        std::cout << "PASS exclusive durable local publication, collisions, concurrency, binary and empty files\n";
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        if (!root.empty()) std::cerr << "Immutable file fixture retained: " << root << '\n';
        return 1;
    }
    return 0;
}

TEST(ImmutableFile, CreateOncePublicationAndConcurrentWriters) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
