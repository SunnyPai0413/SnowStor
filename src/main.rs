//! `snow` 可执行程序的最薄同步入口：解析命令行参数并交给 `snowstor::cli::run` 执行。
//! - 管什么：只负责把业务错误打印到 stderr 并返回标准退出码（0 成功 / 1 失败）。
//! - 绝不会碰什么：没有异步运行时、没有后台监听端口，也不直接碰硬盘或数据库。

use clap::Parser;
use snowstor::cli::{run, Cli};

fn main() -> std::process::ExitCode {
    match run(Cli::parse()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            std::process::ExitCode::FAILURE
        }
    }
}
