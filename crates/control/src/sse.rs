//! SSE 面：workflow 状态事件流。
//!
//! 判例（.research）：DBOS 的 LISTEN/NOTIFY 只有唤醒 hint、无 workflow 状态频道，
//! SSE = list_workflows 轮询 diff（前端无感）。channel 模式：轮询任务广播，接收端即流。

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::response::sse::Event;
use dbos::{WorkflowFilter, WorkflowState};

use crate::state::AppState;

type Snapshot = BTreeMap<String, String>; // workflow_id -> state key

fn state_key(s: &WorkflowState) -> String {
    format!("{s:?}")
}

pub fn workflow_events(state: Arc<AppState>) -> impl futures::Stream<Item = Result<Event, String>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, String>>(64);
    tokio::spawn(async move {
        let mut last: Option<Snapshot> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let filter = WorkflowFilter {
                limit: Some(200),
                sort_desc: true,
                ..WorkflowFilter::default()
            };
            let rows = match state.client.list_workflows(&filter).await {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!(?e, "SSE 轮询失败，本轮跳过");
                    last = None; // 连接异常后重建基线，避免风暴
                    continue;
                }
            };
            let snap: Snapshot = rows
                .iter()
                .map(|r| (r.workflow_id.clone(), state_key(&r.status)))
                .collect();
            let baseline = match &last {
                None => {
                    last = Some(snap);
                    continue; // 首轮只建基线不广播
                }
                Some(b) => b,
            };
            let mut sent = 0;
            for r in &rows {
                let key = state_key(&r.status);
                if baseline.get(&r.workflow_id) != Some(&key) {
                    let ev = Event::default().event("workflow.updated").data(
                        serde_json::json!({
                            "workflow_id": r.workflow_id,
                            "status": key,
                            "app_name": r.app_name,
                            "name": r.name,
                            "updated_at": r.updated_at,
                        })
                        .to_string(),
                    );
                    if tx.send(Ok(ev)).await.is_err() {
                        return; // 客户端断开
                    }
                    sent += 1;
                }
            }
            last = Some(snap);
            if sent > 0 {
                tracing::debug!(sent, "SSE 广播 workflow 事件");
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}
