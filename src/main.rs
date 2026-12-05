fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    oxyproxy_api::runtime::process::load_dotenv_before_runtime(args.get(1..).unwrap_or_default());
    let status = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => {
            let status = runtime.block_on(oxyproxy_api::runtime::process::run(args));
            drop(runtime);
            status
        }
        Err(error) => {
            eprintln!("failed to initialize runtime: {error}");
            1
        }
    };
    std::process::exit(status);
}
