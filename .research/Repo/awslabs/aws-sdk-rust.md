---
type: Repo
license: Apache-2.0
name: awslabs/aws-sdk-rust
role: rejected
stars: 3362
version: 1.167.0
---

aws-sdk-s3 1.167.0 官方 AWS SDK（MSRV 1.94.1，2026-12-23 发版）。连 R2 需 endpoint_url(https://<account>.r2.cloudflarestorage.com) + region('auto') + 静态凭据（Cloudflare 官方示例）。默认 integrity 保护自 1.69.0 起在 Put 加校验和、Get 校验（issue #1240），对 S3 兼容服务有摩擦；另有开放 issue #1387（endpoint 带路径）、#1311（delete_objects e_tag MalformedXML）、#1335（put_object 速度回退）。
