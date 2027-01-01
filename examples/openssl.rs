use ntex::{Service, SharedCfg};
use ntex_mqtt::{MqttError, MqttServer, v3, v5};
use ntex_tls::openssl::SslAcceptor;
use openssl::ssl::{self, SslFiletype, SslMethod};

#[derive(Clone)]
struct Session;

#[derive(Debug)]
struct ServerError;

impl From<()> for ServerError {
    fn from(_: ()) -> Self {
        ServerError
    }
}

impl std::convert::TryFrom<ServerError> for v5::PublishAck {
    type Error = ServerError;

    fn try_from(err: ServerError) -> Result<Self, Self::Error> {
        Err(err)
    }
}

async fn connect_v3(msg: v3::Connect) -> Result<v3::ConnectAck<Session>, ServerError> {
    log::info!("new connection: {:?}", msg);
    Ok(msg.ack(Session, false))
}

async fn publish_v3(publish: v3::Publish) -> Result<(), ServerError> {
    log::info!(
        "incoming publish: {:?} -> {:?}",
        publish.id(),
        publish.topic()
    );
    Ok(())
}

async fn connect_v5(msg: v5::Connect) -> Result<v5::ConnectAck<Session>, ServerError> {
    log::info!("new connection: {:?}", msg);
    Ok(msg.ack(Session))
}

async fn publish_v5(publish: v5::Publish) -> Result<v5::PublishAck, ServerError> {
    log::info!(
        "incoming publish: {:?} -> {:?}",
        publish.id(),
        publish.topic()
    );
    Ok(publish.ack())
}

#[ntex::main]
async fn main() -> std::io::Result<()> {
    // std::env::set_var("RUST_LOG", "ntex=info,ntex_io=trace,ntex_mqtt=trace,openssl=trace");
    env_logger::init();

    // the example uses the certificate of the tests, create a new self-signed one using:
    //   openssl req -x509 -nodes -subj '/CN=localhost' -newkey rsa:4096 -keyout tests/key8.pem -out tests/cert.pem -days 365 -keyform PEM
    //   openssl rsa -in tests/key8.pem -out tests/key.pem
    let mut builder = ssl::SslAcceptor::mozilla_intermediate(SslMethod::tls()).unwrap();
    builder
        .set_private_key_file("./tests/key.pem", SslFiletype::PEM)
        .unwrap();
    builder
        .set_certificate_chain_file("./tests/cert.pem")
        .unwrap();
    let acceptor = builder.build();

    ntex::server::build()
        .bind(
            "mqtt",
            "127.0.0.1:8883",
            SharedCfg::default(),
            async move |_| {
                SslAcceptor::new(acceptor.clone())
                    .map_err(|_err| MqttError::Service(ServerError {}))
                    .and_then(
                        MqttServer::new()
                            .v3(v3::MqttServer::new(publish_v3).build(connect_v3))
                            .v5(v5::MqttServer::new(publish_v5).build(connect_v5)),
                    )
            },
        )?
        .workers(1)
        .run()
        .await
}
