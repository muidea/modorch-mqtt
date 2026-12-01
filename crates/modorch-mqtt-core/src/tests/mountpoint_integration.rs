use super::*;

#[derive(Clone)]
struct MountpointPolicy {
    allowed_protocols: Option<Vec<u8>>,
}

impl ModuleFactory for MountpointPolicy {
    fn descriptor(&self) -> ComponentDescriptor {
        ComponentDescriptor::new(ComponentRef::module("mp-auth"))
    }
    fn create(&self, _: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl Lifecycle for MountpointPolicy {}

impl Module for MountpointPolicy {
    fn descriptor(&self) -> ComponentDescriptor {
        ModuleFactory::descriptor(self)
    }
    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        Ok(Some(HandlerRegistration::Serial {
            handler: Box::new(self.clone()),
            subscriptions: vec![SubscriptionSpec::new(
                1001,
                ComponentRef::module("mp-auth"),
                AUTH_TOPIC,
            )],
        }))
    }
}

#[async_trait]
impl SerialHandler for MountpointPolicy {
    async fn handle(
        &mut self,
        _: &HandlerContext,
        message: MessageEnvelope,
    ) -> FrameworkResult<HandlerReply> {
        let request = message.payload::<AuthRequest>()?;
        let decision: AuthResult = match request.as_ref() {
            AuthRequest::Authenticate(a) => {
                let user = a.username.as_deref().unwrap_or("");
                let (subject, mountpoint, endpoint_id, allowed_protocols) = match user {
                    "t1-user" => (
                        "t1-user",
                        Some("t001/".into()),
                        Some("ep-t1".into()),
                        self.allowed_protocols.clone(),
                    ),
                    "t1-other" => (
                        "t1-other",
                        Some("t001/".into()),
                        Some("ep-t1-other".into()),
                        self.allowed_protocols.clone(),
                    ),
                    "t2-user" => (
                        "t2-user",
                        Some("t002/".into()),
                        Some("ep-t2".into()),
                        self.allowed_protocols.clone(),
                    ),
                    "gateway" => ("gateway", None, None, Some(vec![5])),
                    _ => return Ok(Arc::new(Err::<AuthDecision, AuthError>(AuthError::Denied))),
                };
                Ok(AuthDecision::Principal(Principal {
                    key: PrincipalKey {
                        domain: "platform".into(),
                        subject: subject.into(),
                    },
                    policy_version: 1,
                    expires_at_ms: unix_time_ms() + 60_000,
                    mountpoint,
                    endpoint_id,
                    allowed_protocols,
                }))
            }
            AuthRequest::SessionAttach(_) | AuthRequest::Subscribe(_) => Ok(AuthDecision::Allowed),
            AuthRequest::Publish(ctx) => Ok(AuthDecision::Publish(PublishGrant {
                context: ctx.clone(),
                policy_version: 1,
            })),
        };
        Ok(Arc::new(decision))
    }
}

async fn start_mountpoint_broker(
    mut cfg: MqttBrokerConfig,
    allowed_protocols: Option<Vec<u8>>,
) -> (ApplicationHandle, BrokerHandle) {
    cfg.anonymous_access = false;
    cfg.auth = Some(AuthProviderConfig {
        component: "mp-auth".into(),
        timeout: Duration::from_secs(2),
    });
    let factory = MqttBrokerFactory::new(cfg).unwrap();
    let handle = factory.handle();
    let broker_id = factory.descriptor().id;
    let mut builder = ApplicationBuilder::new("mp-test");
    builder.register_module(factory).unwrap();
    builder
        .register_module(MountpointPolicy { allowed_protocols })
        .unwrap();
    let mut selection = ComponentSelection::new();
    selection.enable_module(broker_id).enable_module("mp-auth");
    let app = builder
        .selection(selection)
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    (app, handle)
}

async fn connect_311_auth(addr: SocketAddr, id: &str, user: &str) -> Result<Client, u8> {
    let mut client = Client(TcpStream::connect(addr).await.unwrap());
    let mut body = string("MQTT");
    body.push(4);
    body.push(0x82); // clean session + username flag
    body.extend(0u16.to_be_bytes());
    body.extend(string(id));
    body.extend(string(user));
    client.send(codec::frame(0x10, &body)).await;
    let reply = client.recv().await;
    assert_eq!(reply.0, 0x20);
    if reply.1[1] == 0 {
        Ok(client)
    } else {
        Err(reply.1[1])
    }
}

async fn connect_5_auth(addr: SocketAddr, id: &str, user: &str) -> Result<Client, u8> {
    let mut client = Client(TcpStream::connect(addr).await.unwrap());
    let mut body = string("MQTT");
    body.push(5);
    body.push(0x82); // clean start + username flag
    body.extend(0u16.to_be_bytes());
    body.push(0); // connect properties length
    body.extend(string(id));
    body.extend(string(user));
    client.send(codec::frame(0x10, &body)).await;
    let reply = client.recv().await;
    assert_eq!(reply.0, 0x20);
    if reply.1[1] == 0 {
        Ok(client)
    } else {
        Err(reply.1[1])
    }
}

fn build_v5_publish_props(
    response_topic: Option<&str>,
    correlation_data: Option<&[u8]>,
    user_properties: &[(&str, &str)],
) -> Vec<u8> {
    let mut props = Vec::new();
    if let Some(rt) = response_topic {
        props.push(0x08);
        props.extend(string(rt));
    }
    if let Some(cd) = correlation_data {
        props.push(0x09);
        props.extend((cd.len() as u16).to_be_bytes());
        props.extend(cd);
    }
    for (k, v) in user_properties {
        props.push(0x26);
        props.extend(string(k));
        props.extend(string(v));
    }
    props
}

fn encode_v5_publish(
    topic: &str,
    payload: &[u8],
    qos: u8,
    packet_id: u16,
    props: &[u8],
) -> Vec<u8> {
    let mut body = string(topic);
    if qos > 0 {
        body.extend(packet_id.to_be_bytes());
    }
    let mut len = props.len();
    loop {
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 0x80;
        }
        body.push(b);
        if len == 0 {
            break;
        }
    }
    body.extend(props);
    body.extend(payload);
    codec::frame(0x30 | (qos << 1), &body)
}

#[tokio::test]
async fn mountpoint_bidirectional_isolation_and_dollar_topic_rejection() {
    let cfg = MqttBrokerConfig {
        mqtt5: true,
        allow_mqtt311: true,
        verified_identity_properties: true,
        ..config()
    };
    let names = cfg.verified_identity_property_names.clone();
    let (app, broker) = start_mountpoint_broker(cfg, None).await;
    let addr = broker.local_addr().unwrap();

    let mut gateway = connect_5_auth(addr, "gw-1", "gateway").await.unwrap();
    super::mqtt5::sub(
        &mut gateway,
        &[("$share/magic-gateway/t001/+/+/+/create", 1)],
        None,
    )
    .await;

    let mut t1 = connect_311_auth(addr, "sensor-01", "t1-user")
        .await
        .unwrap();
    assert_eq!(
        t1.subscribe(&[
            ("dev-01/example/telemetry/created", 1),
            ("replies/sensor-01", 1),
            ("$SYS/#", 1),
        ])
        .await,
        [1, 1, 0x80]
    );

    let mut t2 = connect_311_auth(addr, "tenant2-sub", "t2-user")
        .await
        .unwrap();
    assert_eq!(t2.subscribe(&[("#", 1)]).await, [1]);

    // t1 publishes with MQTT 3.1.1 using pure relative topic & payload.
    t1.publish("dev-01/example/telemetry/create", b"{\"t\":26.5}", 1, false)
        .await;

    // Gateway (mountpoint = None, MQTT 5.0) receives mounted topic + stamped verified properties.
    let (h, b) = gateway.recv().await;
    let p = super::mqtt5::decoded(h, &b);
    assert_eq!(p.topic, b"t001/dev-01/example/telemetry/create"[..]);
    assert_eq!(p.payload, b"{\"t\":26.5}"[..]);
    let props = p.properties.unwrap();
    assert!(
        props
            .user_properties
            .contains(&(names.namespace_key(), "t001".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(names.subject_key(), "t1-user".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(names.client_id_key(), "sensor-01".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(names.endpoint_id_key(), "ep-t1".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(names.client_protocol.clone(), "3.1.1".into()))
    );
    gateway
        .send(codec::frame(0x40, &p.pkid.to_be_bytes()))
        .await;

    // Gateway publishes outbound event & reply into t001 mountpoint; t1 receives stripped topics.
    let gw_props = build_v5_publish_props(
        None,
        None,
        &[(&names.namespace_key(), "internal-should-strip")],
    );
    gateway
        .send(encode_v5_publish(
            "t001/dev-01/example/telemetry/created",
            b"{\"id\":1}",
            1,
            10,
            &gw_props,
        ))
        .await;
    assert_eq!(gateway.recv().await, (0x40, 10u16.to_be_bytes().to_vec()));
    let (topic, payload, _, pkid) = t1.message().await;
    assert_eq!(topic, "dev-01/example/telemetry/created");
    assert_eq!(payload, b"{\"id\":1}");
    t1.ack(pkid.unwrap()).await;

    gateway
        .send(encode_v5_publish(
            "t001/replies/sensor-01",
            b"{\"status\":\"succeeded\"}",
            1,
            11,
            &[],
        ))
        .await;
    assert_eq!(gateway.recv().await, (0x40, 11u16.to_be_bytes().to_vec()));
    let (topic, payload, _, pkid) = t1.message().await;
    assert_eq!(topic, "replies/sensor-01");
    assert_eq!(payload, b"{\"status\":\"succeeded\"}");
    t1.ack(pkid.unwrap()).await;

    // t2 never sees t1 traffic.
    t2.send(vec![0xc0, 0]).await;
    assert_eq!(t2.recv().await, (0xd0, vec![]));

    // Publishing to $-prefixed topic with mountpoint is rejected.
    t1.send(codec::frame(
        0x32,
        &[
            string("$SYS/bad"),
            0u16.to_be_bytes().to_vec(),
            b"x".to_vec(),
        ]
        .concat(),
    ))
    .await;
    assert_eq!(t1.0.read(&mut [0]).await.unwrap(), 0);

    stop(&app).await;
}

#[tokio::test]
async fn protocol_allowlist_and_verified_property_sanitization_matrix() {
    // 1) Broker-level MQTT 5.0-only rejects 3.1.1 CONNECT with 0x01.
    let cfg_v5_only = MqttBrokerConfig {
        allow_mqtt311: false,
        mqtt5: true,
        verified_identity_properties: true,
        ..config()
    };
    let (app, broker) = start_mountpoint_broker(cfg_v5_only, None).await;
    assert_eq!(
        connect_311_auth(broker.local_addr().unwrap(), "c311", "t1-user")
            .await
            .err(),
        Some(1)
    );
    stop(&app).await;

    // 2) Principal-level protocol allowlist & verified property sanitization/stripping (custom prefix).
    let custom_names = VerifiedIdentityPropertyNames {
        prefix: "x-magic-verified-".into(),
        client_protocol: "x-magic-client-protocol".into(),
    };
    let cfg_mixed = MqttBrokerConfig {
        allow_mqtt311: true,
        mqtt5: true,
        verified_identity_properties: true,
        verified_identity_property_names: custom_names.clone(),
        ..config()
    };
    let (app, broker) = start_mountpoint_broker(cfg_mixed, Some(vec![5])).await;
    let addr = broker.local_addr().unwrap();

    // Principal allows only 5.0 -> 3.1.1 rejected with 0x01.
    assert_eq!(
        connect_311_auth(addr, "c311-denied", "t1-user").await.err(),
        Some(1)
    );

    let mut gateway = connect_5_auth(addr, "gw-1", "gateway").await.unwrap();
    super::mqtt5::sub(
        &mut gateway,
        &[("$share/magic-gateway/t001/+/+/+/create", 1)],
        None,
    )
    .await;

    let mut t1_v5 = connect_5_auth(addr, "sensor-v5", "t1-user").await.unwrap();
    super::mqtt5::sub(&mut t1_v5, &[("dev-01/+/+/created", 1)], None).await;

    // External 5.0 client attempts to spoof configured verified properties.
    let spoof_props = build_v5_publish_props(
        Some("replies/sensor-v5"),
        Some(b"corr-99"),
        &[
            (&custom_names.namespace_key(), "t002"),
            (&custom_names.endpoint_id_key(), "evil"),
            (&custom_names.client_protocol, "3.1.1"),
            ("custom-app-key", "kept"),
        ],
    );
    t1_v5
        .send(encode_v5_publish(
            "dev-01/example/telemetry/create",
            b"{\"t\":21}",
            1,
            20,
            &spoof_props,
        ))
        .await;
    assert_eq!(t1_v5.recv().await, (0x40, 20u16.to_be_bytes().to_vec()));

    let (h, b) = gateway.recv().await;
    let p = super::mqtt5::decoded(h, &b);
    assert_eq!(p.topic, b"t001/dev-01/example/telemetry/create"[..]);
    let props = p.properties.unwrap();
    assert_eq!(
        props.response_topic.as_deref(),
        Some("t001/replies/sensor-v5")
    );
    assert_eq!(props.correlation_data.as_deref(), Some(&b"corr-99"[..]));
    assert!(
        !props
            .user_properties
            .iter()
            .any(|(_, v)| v == "t002" || v == "evil" || v == "3.1.1")
    );
    assert!(
        props
            .user_properties
            .contains(&(custom_names.namespace_key(), "t001".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(custom_names.endpoint_id_key(), "ep-t1".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(custom_names.client_protocol.clone(), "5.0".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&("custom-app-key".into(), "kept".into()))
    );
    gateway
        .send(codec::frame(0x40, &p.pkid.to_be_bytes()))
        .await;

    // Outbound delivery to mounted MQTT 5.0 subscriber strips verified properties and mountpoint.
    let out_props = build_v5_publish_props(
        Some("t001/replies/sensor-v5"),
        Some(b"corr-99"),
        &[
            (&custom_names.namespace_key(), "t001"),
            (&custom_names.client_protocol, "5.0"),
            ("event-kind", "created"),
        ],
    );
    gateway
        .send(encode_v5_publish(
            "t001/dev-01/example/telemetry/created",
            b"{\"id\":2}",
            1,
            21,
            &out_props,
        ))
        .await;
    assert_eq!(gateway.recv().await, (0x40, 21u16.to_be_bytes().to_vec()));
    let (h, b) = t1_v5.recv().await;
    let delivered = super::mqtt5::decoded(h, &b);
    assert_eq!(delivered.topic, b"dev-01/example/telemetry/created"[..]);
    let dprops = delivered.properties.unwrap();
    assert_eq!(dprops.response_topic.as_deref(), Some("replies/sensor-v5"));
    assert!(
        dprops
            .user_properties
            .iter()
            .all(|(k, _)| !custom_names.is_reserved(k))
    );
    assert!(
        dprops
            .user_properties
            .contains(&("event-kind".into(), "created".into()))
    );
    t1_v5
        .send(codec::frame(0x40, &delivered.pkid.to_be_bytes()))
        .await;
    stop(&app).await;

    // 3) Principal allows only 3.1.1 -> 5.0 rejected with CONNACK 0x84.
    let cfg_mixed = MqttBrokerConfig {
        allow_mqtt311: true,
        mqtt5: true,
        ..config()
    };
    let (app, broker) = start_mountpoint_broker(cfg_mixed, Some(vec![4])).await;
    assert_eq!(
        connect_5_auth(broker.local_addr().unwrap(), "c5-denied", "t1-user")
            .await
            .err(),
        Some(0x84)
    );
    stop(&app).await;
}

#[tokio::test]
async fn disconnect_by_principal_targets_exact_endpoint_without_affecting_siblings() {
    let cfg = MqttBrokerConfig {
        mqtt5: true,
        allow_mqtt311: true,
        admin: Some(AdminControlConfig {
            subscription_id: 2001,
            allowed_sources: vec![ComponentRef::module("mp-admin")],
        }),
        ..config()
    };
    let (app, broker) = start_mountpoint_broker(cfg, None).await;
    let addr = broker.local_addr().unwrap();

    let mut c1 = connect_311_auth(addr, "client-ep1", "t1-user")
        .await
        .unwrap();
    let mut c2 = connect_311_auth(addr, "client-ep1-other", "t1-other")
        .await
        .unwrap();
    let mut c3 = connect_311_auth(addr, "client-ep2", "t2-user")
        .await
        .unwrap();

    let generation = broker.status().generation;
    let reply = broker
        .state
        .lock()
        .unwrap()
        .admin(
            generation,
            &AdminRequest::DisconnectByPrincipal {
                domain: "platform".into(),
                subject: None,
                endpoint_id: Some("ep-t1".into()),
            },
        )
        .unwrap();
    assert!(matches!(reply, AdminReply::DisconnectedCount(1)));

    // c1 is kicked cleanly; siblings stay alive.
    assert_eq!(c1.0.read(&mut [0]).await.unwrap(), 0);
    c2.send(vec![0xc0, 0]).await;
    assert_eq!(c2.recv().await, (0xd0, vec![]));
    c3.send(vec![0xc0, 0]).await;
    assert_eq!(c3.recv().await, (0xd0, vec![]));

    stop(&app).await;
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn dual_tcp_and_websocket_listeners_share_broker_and_route_with_mountpoint() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

    let cfg = MqttBrokerConfig {
        mqtt5: true,
        allow_mqtt311: true,
        verified_identity_properties: true,
        websocket: Some(WebSocketConfig {
            path: "/mqtt".into(),
            listener: Some("127.0.0.1:0".parse().unwrap()),
        }),
        ..config()
    };
    let names = cfg.verified_identity_property_names.clone();
    let (app, broker) = start_mountpoint_broker(cfg, None).await;
    let tcp_addr = broker.local_addr().unwrap();
    let ws_addr = broker.websocket_addr().unwrap();
    assert_ne!(tcp_addr, ws_addr);

    // Gateway subscribes over raw TCP.
    let mut gw = connect_5_auth(tcp_addr, "gw-ws", "gateway").await.unwrap();
    super::mqtt5::sub(&mut gw, &[("t001/#", 1)], None).await;

    // Tenant t1 client connects over WebSocket listener using MQTT 3.1.1.
    let mut req = format!("ws://{ws_addr}/mqtt")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", "mqtt".parse().unwrap());
    let sock = TcpStream::connect(ws_addr).await.unwrap();
    let (mut ws, _) = tokio_tungstenite::client_async(req, sock).await.unwrap();
    let mut conn_body = string("MQTT");
    conn_body.push(4);
    conn_body.push(0x82);
    conn_body.extend(0u16.to_be_bytes());
    conn_body.extend(string("ws-t1"));
    conn_body.extend(string("t1-user"));
    ws.send(Message::Binary(codec::frame(0x10, &conn_body).into()))
        .await
        .unwrap();
    let connack = ws.next().await.unwrap().unwrap().into_data();
    assert_eq!(connack.as_ref(), [0x20, 2, 0, 0]);

    let mut pub_body = string("inst/pkg/entity/create");
    pub_body.extend_from_slice(br#"{"ws":true}"#);
    ws.send(Message::Binary(codec::frame(0x30, &pub_body).into()))
        .await
        .unwrap();

    let (h, b) = gw.recv().await;
    let p = super::mqtt5::decoded(h, &b);
    assert_eq!(p.topic, b"t001/inst/pkg/entity/create"[..]);
    assert_eq!(p.payload, br#"{"ws":true}"#[..]);
    let props = p.properties.unwrap();
    assert!(
        props
            .user_properties
            .contains(&(names.namespace_key(), "t001".into()))
    );
    assert!(
        props
            .user_properties
            .contains(&(names.client_id_key(), "ws-t1".into()))
    );

    stop(&app).await;
}
