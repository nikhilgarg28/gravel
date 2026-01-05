use std::path::PathBuf;
use std::process::Command;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema_dir = PathBuf::from("schema");
    let src_dir = PathBuf::from("src");

    let flatc_available = Command::new("flatc").arg("--version").output().is_ok();
    if !flatc_available {
        return Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            "flatc is not available",
        )));
    }

    // Generate Rust code from FlatBuffers schema
    let status = Command::new("flatc")
        .arg("--rust")
        .arg("--gen-mutable")
        .arg("--gen-all")
        .arg("--rust-module-root-file")
        .arg("--gen-object-api")
        .arg("-I")
        .arg(&schema_dir)
        .arg("-o")
        .arg(&src_dir.join("generated"))
        .arg(&schema_dir.join("manifest.fbs"))
        .status();

    if let Err(e) = status {
        return Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            e.to_string(),
        )));
    }
    let status = status.unwrap();
    if !status.success() {
        return Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            "Failed to generate FlatBuffers code",
        )));
    } else {
        // set the rerun-if-changed flag for the schema files
        println!(
            "cargo:rerun-if-changed={}",
            schema_dir.display().to_string()
        );
    }
    Ok(())
}

