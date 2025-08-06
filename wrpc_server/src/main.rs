use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use kaspa_rpc_core::api::ops::RpcApiOps;
use kaspa_wrpc_client::WrpcEncoding;
use kaspa_wrpc_server::connection::Connection;
use kaspa_wrpc_server::service::Options;
use workflow_rpc::id::Id64;
use workflow_rpc::server::{
    Messenger, RpcHandler, RpcServer, WebSocketConfig, WebSocketReceiver, WebSocketResult,
    WebSocketSender,
};
use workflow_websocket::server::WebSocketCounters;

use crate::router::Router;
use crate::rpc_core_mock::RpcCoreMock;
use crate::server::Server;

mod router;
mod rpc_core_mock;
mod server;

pub struct KaspaRpcHandler {
    pub server: Server,
    pub options: Arc<Options>,
}

impl KaspaRpcHandler {
    pub fn new(tasks: usize, encoding: WrpcEncoding, options: Arc<Options>) -> KaspaRpcHandler {
        KaspaRpcHandler {
            server: Server::new(
                tasks,
                encoding,
                Some(Arc::new(RpcCoreMock::new())),
                options.clone(),
            ),
            options,
        }
    }
}

#[async_trait]
impl RpcHandler for KaspaRpcHandler {
    type Context = Connection;

    async fn handshake(
        self: Arc<Self>,
        peer: &SocketAddr,
        _sender: &mut WebSocketSender,
        _receiver: &mut WebSocketReceiver,
        messenger: Arc<Messenger>,
    ) -> WebSocketResult<Connection> {
        let connection = self
            .server
            .connect(peer, messenger)
            .await
            .map_err(|err| err.to_string())?;
        Ok(connection)
    }

    async fn disconnect(self: Arc<Self>, ctx: Self::Context, _result: WebSocketResult<()>) {
        self.server.disconnect(ctx).await;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    // let async_runtime = Arc::new(AsyncRuntime::new(2));

    let wrpc_server_counters = Arc::new(WebSocketCounters::default());

    // let wrpc_service = Arc::new(WrpcService::new(
    //     2,
    //     Some(Arc::new(RpcCoreService::new())),
    //     &WrpcEncoding::Borsh,
    //     wrpc_server_counters,
    //     WrpcServerOptions {
    //         listen_address: "127.0.0.1:17110".to_string(),
    //         verbose: true,
    //         ..WrpcServerOptions::default()
    //     },
    // ));

    // Create handle to manage connections
    let rpc_handler = Arc::new(KaspaRpcHandler::new(
        2,
        WrpcEncoding::Borsh,
        Arc::new(Options {
            ..Default::default()
        }),
    ));

    // Create router (initializes Interface registering RPC method and notification handlers)
    let router = Arc::new(Router::new(rpc_handler.server.clone()));
    // Create a server
    let server = RpcServer::new_with_encoding::<Server, Connection, RpcApiOps, Id64>(
        WrpcEncoding::Borsh,
        rpc_handler.clone(),
        router.interface.clone(),
        Some(wrpc_server_counters),
        false,
    );

    let listen_address = "127.0.0.1:17110".to_string();
    rpc_handler.server.start();

    tokio::spawn(async move {
        let _ = server
            .listen(
                server.bind(&listen_address).await.unwrap(),
                Some(WebSocketConfig::default()),
            )
            .await;
    });

    // wait until exit signal
    tokio::signal::ctrl_c().await?;

    Ok(())
}
