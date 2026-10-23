use std::net::IpAddr;

use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "micro-redis", about = "A linearizable Redis subset over RESP2")]
pub struct Args {
    /// TCP port to listen on.
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,

    /// Address to bind to.
    #[arg(short, long, default_value = "127.0.0.1")]
    pub bind: IpAddr,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let args = Args::try_parse_from(["micro-redis"]).unwrap();
        assert_eq!(args.port, 6379);
        assert_eq!(args.bind, "127.0.0.1".parse::<IpAddr>().unwrap());
    }

    #[test]
    fn port_long_and_short() {
        let a = Args::try_parse_from(["micro-redis", "--port", "7000"]).unwrap();
        assert_eq!(a.port, 7000);
        let b = Args::try_parse_from(["micro-redis", "-p", "7000"]).unwrap();
        assert_eq!(b.port, 7000);
    }

    #[test]
    fn port_out_of_range_is_error() {
        assert!(Args::try_parse_from(["micro-redis", "--port", "70000"]).is_err());
    }

    #[test]
    fn bind_parsed() {
        let args = Args::try_parse_from(["micro-redis", "--bind", "0.0.0.0"]).unwrap();
        assert_eq!(args.bind, "0.0.0.0".parse::<IpAddr>().unwrap());
    }
}
