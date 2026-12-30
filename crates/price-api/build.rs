fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    tonic_prost_build::configure()
        .type_attribute(".", "#[derive(serde::Serialize, serde::Deserialize)]")
        .field_attribute("Price.premium_ppm", "#[serde(default)]")
        .compile_fds(protox::compile(["prices.proto"], ["proto"])?)?;
    Ok(())
}
