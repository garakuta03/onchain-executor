//! Shared Host and Origin checks for the two loopback listeners.
use axum::http::{HeaderMap, header};

#[derive(Clone)]
pub(crate) enum Listener {
    Dashboard(u16),
    Mcp(u16),
}

#[derive(Clone)]
pub(crate) struct Access {
    pub listener: Listener,
    pub tailnet: Option<String>,
}

fn authority(value: &str, name: &str) -> bool {
    value == name
        || value.split_once(':').is_some_and(|(host, port)| {
            host == name && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
        })
}

impl Access {
    pub fn local(&self, headers: &HeaderMap) -> bool {
        let mut hosts = headers.get_all(header::HOST).iter();
        let Some(host) = hosts.next().and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let mut origins = headers.get_all(header::ORIGIN).iter();
        let origin = origins.next();
        if hosts.next().is_some() || origins.next().is_some() {
            return false;
        }
        let loopback = ["localhost", "127.0.0.1"];
        let local_host = loopback.iter().any(|name| match self.listener {
            Listener::Dashboard(port) => host == *name || host == format!("{name}:{port}"),
            // rmcp accepts any port on a bare allowed host and folds DNS case.
            Listener::Mcp(_) => authority(&host.to_ascii_lowercase(), name),
        });
        if !local_host
            && !self
                .tailnet
                .as_deref()
                .is_some_and(|name| authority(host, name))
        {
            return false;
        }
        let Some(origin) = origin else { return true };
        let Ok(origin) = origin.to_str() else {
            return false;
        };
        if let Some(name) = &self.tailnet
            && origin
                .strip_prefix("https://")
                .is_some_and(|s| authority(s, name))
        {
            return true;
        }
        let port = match self.listener {
            Listener::Dashboard(port) | Listener::Mcp(port) => port,
        };
        loopback.iter().any(|name| {
            let matches = |expected: &str| match self.listener {
                Listener::Dashboard(_) => origin == expected,
                Listener::Mcp(_) => origin.eq_ignore_ascii_case(expected),
            };
            matches(&format!("http://{name}:{port}"))
                || (port == 80 && matches(&format!("http://{name}")))
        })
    }
}

#[test]
fn dashboard_and_mcp_tailnet_headers() {
    use axum::http::Request;
    let name = "box.tail.ts.net";
    for listener in [Listener::Dashboard(8788), Listener::Mcp(8787)] {
        let mut access = Access {
            listener,
            tailnet: None,
        };
        let check = |access: &Access, builder: axum::http::request::Builder| {
            access.local(builder.body(()).unwrap().headers())
        };
        let get = || Request::get("/").header("Host", name);
        assert!(!check(&access, get()));
        assert!(!check(
            &access,
            Request::get("/")
                .header("Host", "localhost")
                .header("Origin", "https://box.tail.ts.net")
        ));
        access.tailnet = Some(name.into());
        assert!(check(&access, get()));
        assert!(check(
            &access,
            get().header("Origin", "https://box.tail.ts.net")
        ));
        assert!(check(
            &access,
            Request::get("/")
                .header("Host", "box.tail.ts.net:8443")
                .header("Origin", "https://box.tail.ts.net:8443")
        ));
        for host in [
            "foreign.invalid",
            "box.tail.ts.net.evil",
            "box.tail.ts.net:",
            "box.tail.ts.net:abc",
            "box.tail.ts.net:1:2",
            "user@box.tail.ts.net",
        ] {
            assert!(!check(&access, Request::get("/").header("Host", host)));
        }
        for origin in [
            "http://box.tail.ts.net",
            "https://foreign.invalid",
            "https://box.tail.ts.net/path",
            "https://box.tail.ts.net:xyz",
        ] {
            assert!(!check(&access, get().header("Origin", origin)));
        }
        assert!(!check(&access, get().header("Host", name)));
        assert!(!check(
            &access,
            get()
                .header("Origin", "https://box.tail.ts.net")
                .header("Origin", "https://box.tail.ts.net")
        ));
    }
}
