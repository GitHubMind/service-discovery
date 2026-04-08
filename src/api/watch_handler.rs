use axum::extract::{Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::Stream;
use serde::Deserialize;
use std::convert::Infallible;
use tokio::sync::broadcast::error::RecvError;
use crate::store::Store;
use crate::store::kv::{EventType, Revision};

#[derive(Deserialize)]
pub struct WatchQuery {
    pub prefix: Option<String>,
    pub key: Option<String>,
    // 断线重连时带上，只收该 revision 之后的事件，不漏事件
    pub revision: Option<Revision>,
    // "noput"    → 只推送 DELETE（go-zero Publisher 监听自己的 key 用）
    // "nodelete" → 只推送 PUT
    pub filter: Option<String>,
}

// 对标 etcd Watch(key, WithPrefix(), WithRev())
// go-zero Subscriber 建立 SSE 长连接，实时接收服务实例变更
pub async fn watch(
    State(store): State<Store>,
    Query(query): Query<WatchQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // 每个 SSE 连接独立订阅广播频道
    let mut rx = store.kv.read().await.subscribe();
    let min_revision = query.revision.unwrap_or(0);
    let filter_put = query.filter.as_deref() == Some("noput");
    let filter_delete = query.filter.as_deref() == Some("nodelete");

    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    // 跳过断点之前的旧事件
                    if event.kv.mod_revision <= min_revision {
                        continue;
                    }

                    // 事件类型过滤，对标 etcd WithFilterPut
                    match event.event_type {
                        EventType::Put if filter_put => continue,
                        EventType::Delete if filter_delete => continue,
                        _ => {}
                    }

                    // key/prefix 匹配，对标 etcd WithPrefix()
                    let matched = if let Some(ref prefix) = query.prefix {
                        event.kv.key.starts_with(prefix)
                    } else if let Some(ref key) = query.key {
                        event.kv.key == *key
                    } else {
                        true
                    };

                    if matched {
                        let event_name = match event.event_type {
                            EventType::Put => "PUT",
                            EventType::Delete => "DELETE",
                        };
                        let data = serde_json::to_string(&event.kv).unwrap();
                        // yield：产出事件给 SSE 流，状态机暂停等待下一个广播
                        yield Ok(Event::default().event(event_name).data(data));
                    }
                }
                //Tokio 自动触发的，处理 channel 满了情况之下，最旧的被淘汰了。
                Err(RecvError::Lagged(_)) => {
                    yield Ok(Event::default()
                        .event("RESYNC")
                        .data("{\"reason\":\"events_lost\"}"));
                }
                // channel 关闭，结束流
                Err(RecvError::Closed) => break,
            }
        }
    };

    // 每15秒发一次心跳，防止代理服务器断开连接
    Sse::new(stream).keep_alive(
        KeepAlive::new().interval(std::time::Duration::from_secs(15))
    )
}
