use std::{cell::RefCell, fmt, num::NonZeroU16, rc::Rc};

use ntex_bytes::ByteString;
use ntex_error::{Failure, IntoFailure};
use ntex_router::{IntoPattern, Path, RouterBuilder};
use ntex_service::boxed::{self, BoxService, BoxServiceFactory};
use ntex_service::{Ctx, IntoServiceFactory, Service, ServiceFactory};
use ntex_util::HashMap;

use super::{Session, publish::Publish, publish::PublishAck};

/// Type-erased publish handler factory with normalized initialization failures.
type Handler<AppSt, E> = BoxServiceFactory<Session<AppSt>, Publish, PublishAck, E, Failure>;
/// Type-erased publish handler instantiated for one application session.
type HandlerService<AppSt, E> = BoxService<Session<AppSt>, Publish, PublishAck, E>;

/// Builder for routing inbound publishes to topic-pattern handlers.
///
/// Unmatched topics use a required default handler. Matching updates the publish
/// routing path with captured parameters; handler readiness gates the entire router.
///
/// A leading `/` is ignored: `a` and `/a` are one resource, although they are
/// different MQTT topics.
pub struct Router<AppSt, Err> {
    /// Topic patterns mapped to indices in the handler factory list.
    router: RouterBuilder<usize>,
    /// Resource factories in the same order as their route indices.
    handlers: Vec<Handler<AppSt, Err>>,
    /// Fallback factory for publishes without a matching resource.
    default: Handler<AppSt, Err>,
}

impl<AppSt, Err> fmt::Debug for Router<AppSt, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v5::Router").finish()
    }
}

impl<AppSt, Err> Router<AppSt, Err>
where
    AppSt: 'static,
    Err: 'static,
{
    /// Creates a topic router with a fallback publish handler.
    ///
    /// The default handler is used when no resource pattern matches.
    pub fn new<U>(default: impl IntoServiceFactory<U, Session<AppSt>, Publish>) -> Self
    where
        U: ServiceFactory<Session<AppSt>, Publish, Res = PublishAck, Error = Err> + 'static,
        U::InitError: IntoFailure,
    {
        Router {
            router: ntex_router::Router::builder(),
            handlers: Vec::new(),
            default: boxed::factory(default.into_factory().map_init_err(IntoFailure::fail)),
        }
    }

    #[must_use]
    /// Registers a publish handler for a topic path pattern.
    ///
    /// Patterns use `ntex_router` path syntax, not MQTT subscription wildcards.
    ///
    /// # Panics
    ///
    /// Panics if a pattern has malformed dynamic segments, invalid regular expressions,
    /// or repeats a parameter name.
    pub fn resource<T, F, U>(mut self, address: T, service: F) -> Self
    where
        T: IntoPattern,
        F: IntoServiceFactory<U, Session<AppSt>, Publish>,
        U: ServiceFactory<Session<AppSt>, Publish, Res = PublishAck, Error = Err> + 'static,
        U::InitError: IntoFailure,
    {
        self.router.path(address, self.handlers.len());
        self.handlers.push(boxed::factory(
            service.into_factory().map_init_err(IntoFailure::fail),
        ));
        self
    }

    /// Finishes route configuration and returns a per-session service factory.
    pub fn build(self) -> RouterFactory<AppSt, Err> {
        RouterFactory {
            router: self.router.build(),
            handlers: Rc::new(self.handlers),
            default: self.default,
        }
    }
}

impl<AppSt, Err> IntoServiceFactory<RouterFactory<AppSt, Err>, Session<AppSt>, Publish>
    for Router<AppSt, Err>
where
    AppSt: 'static,
    Err: 'static,
{
    fn into_factory(self) -> RouterFactory<AppSt, Err> {
        self.build()
    }
}

/// Compiled topic routes and factories used to create per-session handlers.
pub struct RouterFactory<AppSt, Err> {
    /// Compiled patterns returning indices into the handler list.
    router: ntex_router::Router<usize>,
    /// Shared resource factories instantiated for each new session.
    handlers: Rc<Vec<Handler<AppSt, Err>>>,
    /// Fallback factory instantiated alongside the resource handlers.
    default: Handler<AppSt, Err>,
}

impl<AppSt, Err> fmt::Debug for RouterFactory<AppSt, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v5::RouterFactory").finish()
    }
}

impl<AppSt, Err> ServiceFactory<Session<AppSt>, Publish> for RouterFactory<AppSt, Err>
where
    Err: 'static,
{
    type Res = PublishAck;
    type Error = Err;

    type Service = RouterService<AppSt, Err>;
    type InitError = Failure;

    async fn create(&self, cfg: &Session<AppSt>) -> Result<Self::Service, Self::InitError> {
        let default = self.default.create(cfg).await?;

        let mut handlers = Vec::with_capacity(self.handlers.len());
        for f in self.handlers.as_ref() {
            handlers.push(f.create(cfg).await?);
        }

        Ok(RouterService {
            default,
            handlers,
            router: TopicRouter::new(self.router.clone()),
        })
    }
}

/// Per-session topic router with handler services.
pub struct RouterService<AppSt, Err> {
    /// Topic routes selecting resource handler indices.
    router: TopicRouter,
    /// Fallback handler for unmatched topics.
    default: HandlerService<AppSt, Err>,
    /// Instantiated resource services indexed by the compiled routes.
    handlers: Vec<HandlerService<AppSt, Err>>,
}

impl<AppSt, Err> fmt::Debug for RouterService<AppSt, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v5::RouterService").finish()
    }
}

impl<AppSt, Err: 'static> Service<Session<AppSt>, Publish> for RouterService<AppSt, Err> {
    type Res = PublishAck;
    type Error = Err;

    fn bind(&self, ctx: ntex_service::BindCtx<'_>) {
        for handler in &self.handlers {
            ctx.bind(handler);
        }
        ctx.bind(&self.default);
    }

    #[inline]
    async fn ready(&self, ctx: Ctx<'_, Self, Session<AppSt>>) -> Result<(), Self::Error> {
        for hnd in &self.handlers {
            ctx.ready(hnd).await?;
        }
        ctx.ready(&self.default).await
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, Session<AppSt>>) {
        for hnd in &self.handlers {
            ctx.shutdown(hnd).await;
        }
        ctx.shutdown(&self.default).await;
    }

    async fn call(
        &self,
        mut req: Publish,
        ctx: Ctx<'_, Self, Session<AppSt>>,
    ) -> Result<Self::Res, Self::Error> {
        if let Some(idx) = self.router.recognize(&mut req) {
            ctx.call(&self.handlers[idx], req).await
        } else {
            ctx.call(&self.default, req).await
        }
    }
}

/// Topic routes of one connection, reusing the matches of aliased topics.
pub(super) struct TopicRouter {
    /// Compiled patterns returning handler indices.
    router: ntex_router::Router<usize>,
    /// Handler index and matched routing path of the last topic matched for each alias.
    aliases: RefCell<HashMap<NonZeroU16, (usize, Path<ByteString>)>>,
}

impl TopicRouter {
    pub(super) fn new(router: ntex_router::Router<usize>) -> Self {
        TopicRouter {
            router,
            aliases: RefCell::new(HashMap::default()),
        }
    }

    /// Returns the handler index for a publish and stores captured parameters in its routing path.
    ///
    /// The dispatcher has already resolved the topic alias, it is only a cache key here.
    pub(super) fn recognize(&self, req: &mut Publish) -> Option<usize> {
        let topic = req.topic();
        // an outer router or middleware can skip a prefix or add segments, a cached path
        // would replace them
        let unprocessed = topic.is_empty() && topic.path().len() == topic.get_ref().len();

        let Some(alias) = req.packet().properties.topic_alias.filter(|_| unprocessed) else {
            return self.router.recognize(req.topic_mut()).map(|(idx, _)| *idx);
        };

        let mut aliases = self.aliases.borrow_mut();
        if let Some((idx, path)) = aliases.get(&alias)
            && path.get_ref() == req.topic().get_ref()
        {
            *req.topic_mut() = path.clone();
            return Some(*idx);
        }

        let (idx, _) = self.router.recognize(req.topic_mut())?;
        let mut path = req.topic().clone();
        // do not keep the read buffer in memory
        path.get_mut().trimdown();
        aliases.insert(alias, (*idx, path));
        Some(*idx)
    }
}

/// Unit tests for router formatting, topic alias caching and handler shutdown propagation.
#[cfg(test)]
mod tests {
    use ntex_bytes::Bytes;

    use super::*;
    use crate::{payload::Payload, v5::codec, v5::codec::PublishAckReason};

    /// Creates a `QoS 0` publish with a resolved topic, zero `alias` means no topic alias.
    fn publish(topic: impl Into<ByteString>, alias: u16) -> Publish {
        let pkt = codec::Publish {
            dup: false,
            retain: false,
            qos: codec::QoS::AtMostOnce,
            topic: topic.into(),
            packet_id: None,
            payload_size: 0,
            properties: codec::PublishProperties {
                topic_alias: NonZeroU16::new(alias),
                ..Default::default()
            },
        };
        Publish::new(pkt, Payload::default(), 0)
    }

    /// Creates topic routes for `sensor/{id}` with index 0 and `status` with index 1.
    fn topic_router() -> TopicRouter {
        let mut router = ntex_router::Router::builder();
        router.path("sensor/{id}", 0);
        router.path("status", 1);
        TopicRouter::new(router.build())
    }

    /// STATEMENT: Router debug output identifies the MQTT 5 router type.
    ///
    /// HOW:
    /// - Create a router with a successful fallback publish handler.
    /// - Format it and check that the output contains `v5::Router`.
    #[test]
    fn test_debug() {
        let router: Router<(), ()> =
            Router::new(async |_: Publish| Ok::<_, ()>(PublishAck::new(PublishAckReason::Success)));
        assert!(format!("{router:?}").contains("v5::Router"));
    }

    /// Publish service incrementing a shared counter each time it is shut down.
    struct Tracked(Rc<std::cell::Cell<usize>>);

    impl Service<Session<()>, Publish> for Tracked {
        type Res = PublishAck;
        type Error = ();

        async fn call(&self, _: Publish, _: Ctx<'_, Self, Session<()>>) -> Result<PublishAck, ()> {
            Ok(PublishAck::new(PublishAckReason::Success))
        }

        async fn shutdown(&self, _: Ctx<'_, Self, Session<()>>) {
            self.0.set(self.0.get() + 1);
        }
    }

    /// STATEMENT: Router shutdown reaches resource handlers and the default handler.
    ///
    /// HOW:
    /// - Create a session router with two resources and a default handler, each with its own
    ///   shutdown counter.
    /// - Shut down the pipeline and assert that each handler is shut down once.
    #[ntex::test]
    async fn test_shutdown() {
        use ntex_io::{Io, testing::IoTest};
        use ntex_service::{Pipeline, cfg::SharedCfg, fn_factory};

        use crate::v5::{MqttSink, shared::MqttShared};

        let (_client, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::new("DBG"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            Rc::default(),
        ));
        let ses = Session::new((), MqttSink::new(shared), io.shared());

        let counters: [Rc<std::cell::Cell<usize>>; 3] = Default::default();
        let handler = |idx: usize| {
            let counter = counters[idx].clone();
            fn_factory(async move |_: &Session<()>| Ok::<_, Failure>(Tracked(counter.clone())))
        };
        let factory = Router::new(handler(0))
            .resource("topic1", handler(1))
            .resource("topic2", handler(2))
            .into_factory();

        let svc = Pipeline::new(ses.clone(), factory.create(&ses).await.unwrap());
        svc.shutdown().await;
        assert_eq!(counters.each_ref().map(|c| c.get()), [1, 1, 1]);
    }

    /// STATEMENT: Publishes with a topic alias are routed by their current topic.
    ///
    /// HOW:
    /// - Repeat an alias on a parameterized route and check the handler and the captured value.
    /// - Rebind the alias to another value, another route, an unmatched topic and back.
    /// - Send the same topics with another alias and without an alias.
    /// - Check the instantiated service identifies its type in debug output.
    #[ntex::test]
    async fn test_topic_alias_routing() {
        use crate::v5::{MqttSink, shared::MqttShared};
        use ntex_io::{Io, testing::IoTest};
        use ntex_service::{Pipeline, cfg::SharedCfg};

        let (_client, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::new("alias"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::new(),
            Rc::default(),
        ));
        let ses = Session::new((), MqttSink::new(shared), io.shared());
        let factory = Router::new(async |p: Publish| {
            Ok::<_, ()>(p.ack().reason(ByteString::from_static("fallback")))
        })
        .resource("sensor/{id}", async |p: Publish| {
            let id = ByteString::from(p.topic().get("id").unwrap());
            Ok::<_, ()>(p.ack().reason(id))
        })
        .resource("status", async |p: Publish| {
            Ok::<_, ()>(p.ack().reason(ByteString::from_static("status")))
        })
        .build();
        let service = factory.create(&ses).await.unwrap();
        assert!(format!("{service:?}").contains("v5::RouterService"));
        let svc = Pipeline::new(ses.clone(), service);
        for (topic, alias, expected) in [
            ("sensor/42", 1, "42"),
            ("sensor/42", 1, "42"),
            ("sensor/7", 1, "7"),
            ("status", 1, "status"),
            ("status", 1, "status"),
            ("unmatched", 1, "fallback"),
            ("status", 1, "status"),
            ("sensor/42", 2, "42"),
            ("sensor/42", 0, "42"),
            ("unmatched", 0, "fallback"),
        ] {
            let ack = svc.call(publish(topic, alias)).await.unwrap();
            assert_eq!(ack.reason_string.as_deref(), Some(expected));
        }
    }

    /// STATEMENT: A repeated topic alias reuses the stored match, including captured parameters.
    ///
    /// HOW:
    /// - Match an aliased topic, then change the handler index stored for its alias.
    /// - Check that the same alias and topic return the changed index and the captured value.
    /// - Check that another alias, no alias, and another topic are matched against the routes.
    #[test]
    fn test_topic_alias_reuses_match() {
        let router = topic_router();
        let alias = NonZeroU16::new(1).unwrap();
        assert_eq!(router.recognize(&mut publish("sensor/42", 1)), Some(0));
        router.aliases.borrow_mut().get_mut(&alias).unwrap().0 = 9;

        let mut req = publish("sensor/42", 1);
        assert_eq!(router.recognize(&mut req), Some(9));
        assert_eq!(req.topic().get("id"), Some("42"));

        assert_eq!(router.recognize(&mut publish("sensor/42", 2)), Some(0));
        assert_eq!(router.recognize(&mut publish("sensor/42", 0)), Some(0));
        assert_eq!(router.recognize(&mut publish("sensor/7", 1)), Some(0));
    }

    /// STATEMENT: A stored match does not replace a routing path changed before the router.
    ///
    /// HOW:
    /// - Store a match for an alias, then match the same topic with a segment that is already set.
    ///   Check that each publish keeps its own segment.
    /// - Match a topic with a skipped prefix, then the same alias and topic without skipping it.
    ///   Check that only the first one matches.
    #[test]
    fn test_topic_alias_changed_path() {
        let router = topic_router();
        assert_eq!(router.recognize(&mut publish("sensor/42", 1)), Some(0));
        for tenant in ["a", "b"] {
            let mut req = publish("sensor/42", 1);
            req.topic_mut().add_static("tenant", tenant);
            assert_eq!(router.recognize(&mut req), Some(0));
            assert_eq!(req.topic().get("tenant"), Some(tenant));
            assert_eq!(req.topic().get("id"), Some("42"));
        }

        let mut req = publish("eu/sensor/42", 2);
        req.topic_mut().skip(3);
        assert_eq!(router.recognize(&mut req), Some(0));
        assert_eq!(router.recognize(&mut publish("eu/sensor/42", 2)), None);
    }

    /// STATEMENT: A stored match does not keep the read buffer of its publish in memory.
    ///
    /// HOW:
    /// - Match an aliased topic that is a view into a larger buffer and too long to be stored inline.
    /// - Check that the stored topic is equal but is not a view into that buffer.
    #[test]
    fn test_topic_alias_releases_read_buffer() {
        let topic = format!("sensor/{}", "x".repeat(64));
        let mut buf = topic.clone().into_bytes();
        buf.resize(4096, 0);
        let buf = Bytes::from(buf);
        let view = ByteString::try_from(buf.slice(..topic.len())).unwrap();
        assert_eq!(view.as_ptr(), buf.as_ptr());

        let router = topic_router();
        assert_eq!(router.recognize(&mut publish(view, 1)), Some(0));

        let aliases = router.aliases.borrow();
        let (_, path) = &aliases[&NonZeroU16::new(1).unwrap()];
        assert_eq!(path.get_ref().as_str(), topic);
        assert_ne!(path.get_ref().as_ptr(), buf.as_ptr());
    }
}
