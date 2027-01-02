//! worker-tls 冒烟：grip 指纹面纯函数验证（无网络）。

#[test]
fn grip_fingerprint_roundtrip() {
    use grip::fp::{compute_ja3, compute_ja4};
    use grip::tls::client_hello::ClientHello;
    use grip::tls::ClientHelloBuilder;

    let raw = ClientHelloBuilder::new()
        .with_sni(Some("example.com".to_string()))
        .build();
    let ch = ClientHello::parse(&raw).unwrap();
    let ja3 = compute_ja3(&ch);
    let ja4 = compute_ja4(&ch);
    assert!(ja4.0.starts_with('t'), "JA4 须以 t 开头: {}", ja4.0);
    assert!(!ja3.is_empty());
}
