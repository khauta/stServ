use std::env;
use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let repo_root = manifest_dir
        .join("../../..")
        .canonicalize()
        .expect("failed to resolve StreamCore repo root");

    let header = repo_root.join("abi/streamcore.h");
    println!("cargo:rerun-if-changed={}", header.display());
    println!("cargo:rerun-if-changed={}", repo_root.join("abi/streamcore_abi.cpp").display());
    println!("cargo:rerun-if-changed={}", repo_root.join("CMakeLists.txt").display());
    println!("cargo:rerun-if-changed={}", repo_root.join("core").display());
    println!("cargo:rerun-if-changed={}", repo_root.join("transport").display());

    // Build static libstreamcore + streamcore_transport + streamcore_core for
    // self-contained Rust binaries with zero runtime LD_LIBRARY_PATH coupling.
    let dst = cmake::Config::new(&repo_root)
        .define("SC_BUILD_SHARED", "OFF")
        .define("SC_BUILD_TRANSPORT", "ON")
        .define("SC_BUILD_TESTS", "OFF")
        .define("SC_WARNINGS_AS_ERRORS", "ON")
        .build_target("streamcore")
        .build();

    let build_dir = dst.join("build");
    println!("cargo:rustc-link-search=native={}", build_dir.display());
    println!("cargo:rustc-link-search=native={}", build_dir.join("core").display());
    println!("cargo:rustc-link-search=native={}", build_dir.join("transport").display());

    // Link order matters for GNU ld static archives (dependents before dependencies).
    println!("cargo:rustc-link-lib=static=streamcore");
    println!("cargo:rustc-link-lib=static=streamcore_transport");
    println!("cargo:rustc-link-lib=static=streamcore_core");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "linux" {
        println!("cargo:rustc-link-lib=dylib=stdc++");
        println!("cargo:rustc-link-lib=dylib=pthread");
    } else if target_os == "macos" || target_os == "ios" {
        println!("cargo:rustc-link-lib=dylib=c++");
    }

    // Generate FFI bindings directly from abi/streamcore.h via bindgen + libclang.
    let mut bg = bindgen::Builder::default()
        .header(header.to_str().expect("non-UTF-8 header path"))
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .allowlist_function("sc_.*")
        .allowlist_type("sc_.*")
        .allowlist_var("SC_.*")
        .prepend_enum_name(false)
        .derive_debug(true)
        .derive_default(true);

    // Some Linux distributions ship libclang without clang's own resource headers;
    // discover the active C compiler's builtin include directory dynamically.
    let cc = env::var("CC").unwrap_or_else(|_| "cc".to_string());
    if let Ok(out) = std::process::Command::new(&cc)
        .arg("-print-file-name=include")
        .output()
    {
        if out.status.success() {
            let dir = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !dir.is_empty() && dir != "include" && std::path::Path::new(&dir).is_dir() {
                bg = bg.clang_arg("-isystem").clang_arg(dir);
            }
        }
    }

    let bindings = bg
        .generate()
        .expect("bindgen failed to generate StreamCore C11 ABI bindings");

    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap());
    bindings
        .write_to_file(out_path.join("bindings.rs"))
        .expect("failed to write generated bindings.rs");
}
