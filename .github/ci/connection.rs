use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_graphql::{EmptyMutation, EmptySubscription, Object, Schema, http::WebSocketProtocols};
use async_graphql_warp::GraphQLWebSocket;
use futures_util::{StreamExt, future, sink, stream};
use warp::ws::Message;

struct Query;

#[Object]
impl Query {
    async fn value(&self) -> i32 {
        42
    }
}

#[tokio::test]
async fn disconnected_sink_terminates_without_retry_or_panic() {
    let attempts = Arc::new(Mutex::new(0));
    let sent = attempts.clone();
    let sink = sink::unfold((), move |(), _: Message| {
        *sent.lock().unwrap() += 1;
        future::ready(Err::<(), _>(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "peer disconnected",
        )))
    });
    let input =
        stream::iter([Ok(Message::text(r#"{"type":"connection_init"}"#))]).chain(stream::pending());
    let connection = GraphQLWebSocket::new_with_pair(
        sink,
        input,
        Schema::new(Query, EmptyMutation, EmptySubscription),
        WebSocketProtocols::SubscriptionsTransportWS,
    );

    tokio::time::timeout(Duration::from_secs(2), connection.serve())
        .await
        .expect("a disconnected sink must terminate the connection");
    assert_eq!(*attempts.lock().unwrap(), 1);
}

#[tokio::test]
async fn successful_connection_acknowledges_then_terminates() {
    let messages = Arc::new(Mutex::new(Vec::new()));
    let sent = messages.clone();
    let sink = sink::unfold((), move |(), message: Message| {
        sent.lock()
            .unwrap()
            .push(message.to_str().unwrap().to_owned());
        future::ready(Ok::<(), io::Error>(()))
    });
    let input = stream::iter([
        Ok(Message::text(r#"{"type":"connection_init"}"#)),
        Ok(Message::text(r#"{"type":"connection_terminate"}"#)),
    ]);
    let connection = GraphQLWebSocket::new_with_pair(
        sink,
        input,
        Schema::new(Query, EmptyMutation, EmptySubscription),
        WebSocketProtocols::SubscriptionsTransportWS,
    );

    tokio::time::timeout(Duration::from_secs(2), connection.serve())
        .await
        .expect("connection termination must finish");
    assert_eq!(*messages.lock().unwrap(), [r#"{"type":"connection_ack"}"#]);
}
