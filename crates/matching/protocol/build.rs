fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    let files = [
        "events.proto",
        "market_data.proto",
        "order_entry.proto",
        "contract_admin.proto",
        "upgrade.proto",
    ];
    tonic_prost_build::configure()
        .btree_map(".")
        .type_attribute(
            "exchange.v1.MemberVersion",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .compile_fds(protox::compile(files, ["proto"])?)?;
    Ok(())
}
