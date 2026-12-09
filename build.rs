fn main() {
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = std::env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();

    if target_os == "windows" {
        // Workaround for ntgcalls-sys 4.0.0-beta07 on Windows, where boost::process::v2
        // references CommandLineToArgvW and SHGetFileInfoW from shell32.lib.
        println!("cargo:rustc-link-lib=dylib=shell32");

        if target_env == "msvc" {
            // Prebuilt static ntgcalls.lib omits OpenH264 PDB files (LNK4099) and references
            // static CRT defaultlib alongside Rust's dynamic CRT (LNK4098).
            println!("cargo:rustc-link-arg=/IGNORE:4099");
            println!("cargo:rustc-link-arg=/NODEFAULTLIB:libcmt");
        }
    }
}
