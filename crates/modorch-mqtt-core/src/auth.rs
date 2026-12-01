use crate::diagnostics::{self, Stage};
use crate::{codec::Connect, config::MqttBrokerConfig, connection::ConnectionLifetime};
use modorch::{
    CancellationToken, ComponentRef, Destination, EventHub, ExternalEventHub, MessageOptions,
};
use modorch_mqtt_api::*;
use std::{sync::Arc, time::Duration};
use tokio::{sync::Notify, time::Instant};

enum Hub<'a> {
    External(&'a ExternalEventHub),
    Internal(&'a EventHub),
}

async fn call(
    hub: Hub<'_>,
    config: &MqttBrokerConfig,
    request: AuthRequest,
) -> Result<AuthDecision, MqttError> {
    let provider = config.auth.as_ref().ok_or(MqttError::NotAuthorized)?;
    let destination = Destination::Component(ComponentRef::module(&provider.component));
    let cost = match &request {
        AuthRequest::Authenticate(a) => {
            512 + a.client_id.len()
                + a.username.as_ref().map_or(0, String::len)
                + a.password.as_ref().map_or(0, |v| v.len())
        }
        AuthRequest::Subscribe(a) => 1024 + a.client_id.len() + a.filter.len(),
        AuthRequest::Publish(a) => {
            1024 + a.topic.len()
                + a.client_id.as_ref().map_or(0, String::len)
                + a.response_topic.as_ref().map_or(0, String::len)
                + a.internal_source.as_ref().map_or(0, String::len)
        }
        AuthRequest::SessionAttach(a) => 2048 + a.client_id.len(),
    };
    let options = MessageOptions {
        payload_bytes: Some(cost),
        ..Default::default()
    };
    let operation = match hub {
        Hub::External(hub) => {
            hub.request::<_, AuthResult>(AUTH_TOPIC, destination, request, options)
        }
        Hub::Internal(hub) => {
            hub.request::<_, AuthResult>(AUTH_TOPIC, destination, request, options)
        }
    }
    .map_err(|_| MqttError::NotAuthorized)?;
    operation
        .wait(provider.timeout)
        .await
        .map_err(|_| MqttError::NotAuthorized)?
        .as_ref()
        .clone()
        .map_err(|_| MqttError::NotAuthorized)
}

pub(crate) async fn attach(
    life: &ConnectionLifetime,
    hub: &ExternalEventHub,
    mut connect: Connect,
    cancel: &CancellationToken,
    deadline: Instant,
    peer_addr: std::net::SocketAddr,
) -> Result<(String, u64, bool, Arc<Notify>, Principal), MqttError> {
    let peer_ip = peer_addr.ip();
    let config = life.state.lock().unwrap().config.clone();
    if connect.client_id.len() > config.max_client_id_bytes
        || (connect.client_id.is_empty() && !connect.clean && connect.v5.is_none())
    {
        return Err(MqttError::Protocol("invalid ClientID"));
    }
    let assigned = connect.client_id.is_empty();
    if assigned {
        connect.client_id = life.state.lock().unwrap().assign_client_id()?;
    }
    let protocol_level = if connect.v5.is_some() { 5 } else { 4 };
    let authorize = async {
        let principal = if config.auth.is_some() {
            diagnostics::phase(&life.diagnostics, Stage::Authenticate);
            let request = Authenticate {
                client_id: connect.client_id.clone(),
                username: connect.username.take(),
                password: connect.password.take(),
                peer_ip,
                protocol_level,
            };
            match call(
                Hub::External(hub),
                &config,
                AuthRequest::Authenticate(request),
            )
            .await?
            {
                AuthDecision::Principal(principal)
                    if principal.is_valid() && !principal.key.domain.starts_with("$anonymous/") =>
                {
                    principal
                }
                _ => return Err(MqttError::NotAuthorized),
            }
        } else {
            if connect.username.is_some() || connect.password.is_some() {
                return Err(MqttError::NotAuthorized);
            }
            Principal {
                key: PrincipalKey {
                    domain: format!("$anonymous/{}", config.name),
                    subject: "anonymous".into(),
                },
                policy_version: 0,
                expires_at_ms: u64::MAX,
                mountpoint: None,
                endpoint_id: None,
                allowed_protocols: None,
            }
        };
        if !principal.allows_protocol(protocol_level) {
            return Err(MqttError::Unsupported("MQTT protocol level"));
        }
        if let Some(will) = connect.will.as_mut() {
            if let Some(mp) = principal.mountpoint.as_deref() {
                will.topic = apply_mountpoint_topic(Some(mp), &will.topic)?;
                if let Some(resp) = will.properties.response_topic.as_deref() {
                    will.properties.response_topic = Some(apply_mountpoint_topic(Some(mp), resp)?);
                }
            }
            if config.verified_identity_properties {
                sanitize_and_stamp_verified_properties(
                    will,
                    &principal,
                    &connect.client_id,
                    connect.v5.is_some(),
                    &config.verified_identity_property_names,
                );
            }
        }
        let (view, subscriptions, _snapshot_charge) =
            life.state
                .lock()
                .unwrap()
                .auth_view(&principal, &connect.client_id, connect.clean)?;
        if assigned && view.existing_owner.is_some() {
            return Err(MqttError::SessionConflict);
        }
        if view
            .existing_owner
            .as_ref()
            .is_some_and(|owner| owner != &principal.key)
        {
            return Err(MqttError::NotAuthorized);
        }
        let mut will_grant = None;
        if config.auth.is_some() {
            diagnostics::phase(&life.diagnostics, Stage::SessionAuthorize);
            if !matches!(
                call(
                    Hub::External(hub),
                    &config,
                    AuthRequest::SessionAttach(view.clone())
                )
                .await?,
                AuthDecision::Allowed
            ) {
                return Err(MqttError::NotAuthorized);
            }
            for filter in subscriptions {
                diagnostics::phase(&life.diagnostics, Stage::SubscriptionAuthorize);
                let filter = acl_filter(&filter, connect.v5.is_some());
                subscribe(hub, &config, &principal, &connect.client_id, filter).await?;
            }
            if let Some(will) = &connect.will {
                diagnostics::phase(&life.diagnostics, Stage::WillAuthorize);
                will_grant = publish(
                    hub,
                    &config,
                    &principal,
                    &connect.client_id,
                    will,
                    PublishKind::Will,
                )
                .await?;
            }
        }
        Ok((principal, view.expected_version, will_grant))
    };
    let (principal, expected_version, will_grant) = tokio::select! { biased;
        _ = cancel.cancelled() => return Err(MqttError::Closed),
        _ = tokio::time::sleep_until(deadline) => return Err(MqttError::NotAuthorized),
        result = authorize => result?,
    };
    // Waiting for the gate is cancel-safe; after acquisition even a failed
    // attach must commit deferred detaches. Never drop an in-progress commit.
    diagnostics::phase(&life.diagnostics, Stage::AttachGate);
    let transaction = tokio::select! { biased;
        _ = cancel.cancelled() => return Err(MqttError::Closed),
        _ = tokio::time::sleep_until(deadline) => return Err(MqttError::NotAuthorized),
        result = life.persistence.begin(&life.state) => result?,
    };
    let attached = life.state.lock().unwrap().attach_with_peer(
        life.generation,
        &connect,
        cancel.clone(),
        &principal,
        expected_version,
        will_grant,
        Some(peer_addr),
    );
    diagnostics::phase(&life.diagnostics, Stage::AttachCommit);
    transaction
        .commit(crate::persistence::Hub::External(hub))
        .await?;
    let attached = attached?;
    Ok((attached.0, attached.1, attached.2, attached.3, principal))
}

pub(crate) async fn subscribe(
    hub: &ExternalEventHub,
    config: &MqttBrokerConfig,
    principal: &Principal,
    client_id: &str,
    filter: String,
) -> Result<(), MqttError> {
    if !principal.is_valid() {
        return Err(MqttError::NotAuthorized);
    }
    if config.auth.is_none() {
        return Ok(());
    }
    match call(
        Hub::External(hub),
        config,
        AuthRequest::Subscribe(AuthorizeSubscribe {
            principal: principal.clone(),
            client_id: client_id.to_owned(),
            filter,
        }),
    )
    .await?
    {
        AuthDecision::Allowed if principal.is_valid() => Ok(()),
        _ => Err(MqttError::NotAuthorized),
    }
}

pub(crate) async fn publish(
    hub: &ExternalEventHub,
    config: &MqttBrokerConfig,
    principal: &Principal,
    client_id: &str,
    message: &MqttMessage,
    kind: PublishKind,
) -> Result<Option<PublishGrant>, MqttError> {
    if !principal.is_valid() {
        return Err(MqttError::NotAuthorized);
    }
    if config.auth.is_none() {
        return Ok(None);
    }
    let context = PublishAuthContext {
        principal: Some(principal.clone()),
        client_id: Some(client_id.to_owned()),
        response_topic: message.properties.response_topic.clone(),
        internal_source: None,
        topic: message.topic.clone(),
        qos: message.qos,
        retain: message.retain,
        kind,
    };
    match call(
        Hub::External(hub),
        config,
        AuthRequest::Publish(context.clone()),
    )
    .await?
    {
        AuthDecision::Publish(grant)
            if grant.context == context
                && grant.policy_version == principal.policy_version
                && principal.is_valid() =>
        {
            Ok(Some(grant))
        }
        _ => Err(MqttError::NotAuthorized),
    }
}

pub(crate) async fn authorize_internal(
    hub: &EventHub,
    config: &MqttBrokerConfig,
    source: &ComponentRef,
    request: &MqttPublishRequest,
) -> Result<(), MqttError> {
    if config.auth.is_none() {
        return Ok(());
    }
    let context = PublishAuthContext {
        principal: None,
        client_id: None,
        response_topic: None,
        internal_source: Some(source.to_string()),
        topic: request.topic.clone(),
        qos: request.qos,
        retain: request.retain,
        kind: PublishKind::InternalPublish,
    };
    match call(
        Hub::Internal(hub),
        config,
        AuthRequest::Publish(context.clone()),
    )
    .await?
    {
        AuthDecision::Publish(grant) if grant.context == context => Ok(()),
        _ => Err(MqttError::NotAuthorized),
    }
}

pub(crate) fn expiry(principal: &Principal) -> Duration {
    Duration::from_millis(
        principal
            .expires_at_ms
            .saturating_sub(unix_time_ms())
            .min(86400000),
    )
}

/// Convert the actual expiry, without turning long-lived identities into a
/// one-day session limit. The bounded `expiry` helper is for provider waits.
pub(crate) fn deadline(principal: &Principal) -> Option<Instant> {
    if principal.expires_at_ms == u64::MAX {
        return None;
    }
    Instant::now().checked_add(Duration::from_millis(
        principal.expires_at_ms.saturating_sub(unix_time_ms()),
    ))
}

pub(crate) fn acl_filter(filter: &str, v5: bool) -> String {
    #[cfg(feature = "mqtt5")]
    if v5 {
        if let Some((_, f)) = crate::mqtt5::shared_filter(filter) {
            return f.to_owned();
        }
    }
    let _ = v5;
    filter.to_owned()
}

pub(crate) fn apply_mountpoint_topic(
    mountpoint: Option<&str>,
    topic: &str,
) -> Result<String, MqttError> {
    let Some(prefix) = mountpoint else {
        return Ok(topic.to_owned());
    };
    if topic.starts_with('$') {
        return Err(MqttError::NotAuthorized);
    }
    let mounted = format!("{prefix}{topic}");
    crate::codec::validate_topic(&mounted)?;
    Ok(mounted)
}

pub(crate) fn apply_mountpoint_filter(
    mountpoint: Option<&str>,
    filter: &str,
    v5: bool,
) -> Result<String, MqttError> {
    let Some(prefix) = mountpoint else {
        return Ok(filter.to_owned());
    };
    #[cfg(feature = "mqtt5")]
    if v5 && filter.starts_with("$share/") {
        let Some((group, actual)) = crate::mqtt5::shared_filter(filter) else {
            return Err(MqttError::NotAuthorized);
        };
        if actual.starts_with('$') {
            return Err(MqttError::NotAuthorized);
        }
        let mounted_actual = format!("{prefix}{actual}");
        crate::codec::validate_filter(&mounted_actual)?;
        let mounted = format!("$share/{group}/{mounted_actual}");
        crate::codec::validate_filter(&mounted)?;
        return Ok(mounted);
    }
    let _ = v5;
    if filter.starts_with('$') {
        return Err(MqttError::NotAuthorized);
    }
    let mounted = format!("{prefix}{filter}");
    crate::codec::validate_filter(&mounted)?;
    Ok(mounted)
}

pub(crate) fn strip_verified_properties(
    message: &mut MqttMessage,
    names: &VerifiedIdentityPropertyNames,
) {
    message
        .properties
        .user_properties
        .retain(|(k, _)| !names.is_reserved(k));
}

pub(crate) fn sanitize_and_stamp_verified_properties(
    message: &mut MqttMessage,
    principal: &Principal,
    client_id: &str,
    protocol_v5: bool,
    names: &VerifiedIdentityPropertyNames,
) {
    strip_verified_properties(message, names);
    let namespace = principal
        .mountpoint
        .as_deref()
        .map(|m| m.trim_end_matches('/'))
        .filter(|m| !m.is_empty())
        .unwrap_or(&principal.key.domain);
    message
        .properties
        .user_properties
        .push((names.namespace_key(), namespace.to_owned()));
    message
        .properties
        .user_properties
        .push((names.subject_key(), principal.key.subject.clone()));
    message
        .properties
        .user_properties
        .push((names.client_id_key(), client_id.to_owned()));
    message.properties.user_properties.push((
        names.client_protocol.clone(),
        if protocol_v5 { "5.0" } else { "3.1.1" }.into(),
    ));
    if let Some(endpoint_id) = &principal.endpoint_id {
        message
            .properties
            .user_properties
            .push((names.endpoint_id_key(), endpoint_id.clone()));
    }
}
