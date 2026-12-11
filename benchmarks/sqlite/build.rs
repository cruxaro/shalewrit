use std::{env, path::PathBuf, process::Command};
fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    assert!(
        Command::new("cc")
            .args([
                "-std=c11", "-O3", "-Wall", "-Wextra", "-Werror", "-c", "sqlite.c", "-o"
            ])
            .arg(out.join("sqlite.o"))
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("ar")
            .arg("rcs")
            .arg(out.join("libbenchadapter.a"))
            .arg(out.join("sqlite.o"))
            .status()
            .unwrap()
            .success()
    );
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=benchadapter");
    println!("cargo:rustc-link-lib=sqlite3");
    println!("cargo:rerun-if-changed=sqlite.c");
}
