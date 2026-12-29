---
type: File
name: crates/rmcp/Cargo.toml
repo: modelcontextprotocol/rust-sdk
---

rmcp 3.17.1 的 feature 定义与依赖清单

## 机制

default = [base64, chrono, macros, server, skill-digest]；transport-io、transport-streamable-http-server、transport-streamable-http-server-session、transport-worker、elicitation、auth、schemars 均不在默认集，需显式开启；依赖 thiserror 2、schemars 1(可选)、tokio 1、serde 1、futures 0.3、reqwest 0.13(可选)；workspace rust-version=1.88、license Apache-2.0。

## 角色

控制平面 Cargo.toml feature 组合依据
