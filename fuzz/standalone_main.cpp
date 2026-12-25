/*
 * Runs a harness without libFuzzer, so any compiler (and any sanitizer) can
 * execute it under ctest. Usage: <harness> [crash-or-corpus-file...]
 * With no files it replays a fixed, seeded set of pseudo-random inputs.
 */
#include "fuzz/fuzz_input.hpp"

#include <fstream>
#include <iterator>
#include <random>
#include <vector>

int main(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        std::ifstream f(argv[i], std::ios::binary);
        if (!f) {
            std::fprintf(stderr, "cannot open %s\n", argv[i]);
            return 2;
        }
        const std::vector<char> raw((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
        const std::vector<uint8_t> bytes(raw.begin(), raw.end());
        (void)LLVMFuzzerTestOneInput(bytes.data(), bytes.size());
    }
    if (argc > 1) {
        return 0;
    }
    std::mt19937 rng(0x53C0u);
    for (int run = 0; run < 3000; ++run) {
        std::vector<uint8_t> bytes(rng() % 1024u);
        for (uint8_t& b : bytes) {
            b = static_cast<uint8_t>(rng());
        }
        (void)LLVMFuzzerTestOneInput(bytes.data(), bytes.size());
    }
    std::printf("PASS: 3000 seeded inputs\n");
    return 0;
}
