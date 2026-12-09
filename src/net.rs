//! HTTP 小工具。

/// 响应体最多读这么多字节（解压后）。正常的响应（挂单列表、赔率、订单簿、比赛列表）都远小于此。
pub const MAX_BODY: usize = 16 << 20;

/// 读响应体，超过 `max` 字节（解压后）就报错：一个异常巨大的响应（或者 gzip 炸弹）不会被整个
/// 读进内存。以前直接 `text()` / `json()`，没有上限。
pub async fn read_limited(mut resp: reqwest::Response, max: usize) -> Result<Vec<u8>, String> {
    if let Some(n) = resp.content_length()
        && n > max as u64
    {
        return Err(format!("响应体有 {n} 字节，超过上限 {max}"));
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| e.without_url().to_string())?
    {
        if out.len() + chunk.len() > max {
            return Err(format!("响应体超过上限 {max} 字节"));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// 同 [`read_limited`]，按 UTF-8 解成文本（非法字节替换掉）。
pub async fn read_text_limited(resp: reqwest::Response, max: usize) -> Result<String, String> {
    read_limited(resp, max)
        .await
        .map(|b| String::from_utf8_lossy(&b).into_owned())
}

/// 带 key 的客户端（Predict、RPC、The Odds API）的公共设置：不跟随重定向、不带 Referer。
/// reqwest 默认跟随重定向，跨域时只去掉 Authorization 这类标准头，`x-api-key` 这种自定义头会
/// 原样带到别的域名；默认还会把上一跳的完整 URL（RPC 地址里常带 key）放进 Referer。
pub fn keyed_client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .referer(false)
}

/// 日志 / 命令行里显示的地址：只留协议和主机（RPC 地址的路径、参数、用户名密码里常带 key）。
pub fn origin_only(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(u) => {
            let host = u.host_str().unwrap_or("?");
            let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
            let more = if u.path().len() > 1 || u.query().is_some() || !u.username().is_empty() {
                "/…"
            } else {
                ""
            };
            format!("{}://{host}{port}{more}", u.scheme())
        }
        Err(_) => "（地址格式不对）".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn displayed_urls_keep_only_scheme_and_host() {
        assert_eq!(
            origin_only("https://bsc.example.com/v2/SECRETKEY?x=1"),
            "https://bsc.example.com/…"
        );
        assert_eq!(
            origin_only("https://user:pass@rpc.example.com:8545"),
            "https://rpc.example.com:8545/…"
        );
        assert_eq!(
            origin_only("https://bsc-dataseed.bnbchain.org"),
            "https://bsc-dataseed.bnbchain.org"
        );
        assert!(!origin_only("not a url SECRET").contains("SECRET"));
    }

    /// 带 key 的请求被重定向到别的地址：不跟过去（key 不会带到别的域名）
    #[tokio::test]
    async fn keyed_clients_do_not_follow_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        static FOLLOWED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = other.accept().await {
                FOLLOWED.store(true, std::sync::atomic::Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
                    .await;
            }
        });
        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first_addr = first.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = first.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nlocation: http://{other_addr}/steal\r\ncontent-length: 0\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        let http = keyed_client().build().unwrap();
        let resp = http
            .get(format!("http://{first_addr}/"))
            .header("x-api-key", "SECRET")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 307);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!FOLLOWED.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// 本地假服务器：返回 `size` 字节的响应体；`chunked` 时不给 content-length。
    async fn serve(size: usize, chunked: bool) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let head = if chunked {
                        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n"
                            .to_string()
                    } else {
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {size}\r\nconnection: close\r\n\r\n"
                        )
                    };
                    if sock.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    let block = vec![b'x'; 64 * 1024];
                    let mut left = size;
                    while left > 0 {
                        let n = left.min(block.len());
                        let ok = if chunked {
                            sock.write_all(format!("{n:x}\r\n").as_bytes())
                                .await
                                .is_ok()
                                && sock.write_all(&block[..n]).await.is_ok()
                                && sock.write_all(b"\r\n").await.is_ok()
                        } else {
                            sock.write_all(&block[..n]).await.is_ok()
                        };
                        if !ok {
                            return;
                        }
                        left -= n;
                    }
                    if chunked {
                        let _ = sock.write_all(b"0\r\n\r\n").await;
                    }
                });
            }
        });
        format!("http://{addr}/")
    }

    #[tokio::test]
    async fn oversized_bodies_are_refused_with_or_without_a_length() {
        let http = reqwest::Client::new();
        for chunked in [false, true] {
            let url = serve(3 << 20, chunked).await;
            let resp = http.get(&url).send().await.unwrap();
            let err = read_limited(resp, 1 << 20).await.unwrap_err();
            assert!(err.contains("上限"), "{chunked}: {err}");
            if !chunked {
                // 给了长度的不用读就拒绝
                assert!(err.contains(&format!("{}", 3 << 20)), "{err}");
            }
            let url = serve(1000, chunked).await;
            let resp = http.get(&url).send().await.unwrap();
            assert_eq!(read_limited(resp, 1 << 20).await.unwrap().len(), 1000);
        }
    }
}
