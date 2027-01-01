//! Fail-closed static topic authorization for the callback-free facade.

use std::collections::{HashMap, HashSet};

use crate::FacadeError;

const MAX_ACL_RULES: usize = 4096;

/// One exact client/topic allow rule. The installed policy denies all other
/// combinations. Wildcards in a subscription rule are literal filter syntax,
/// not a pattern authorizing other filters or publish topic names.
#[derive(Debug, Clone, uniffi::Record)]
pub struct TopicRule {
    /// Exact MQTT client ID.
    pub client_id: String,
    /// Exact publish topic name and/or subscription filter.
    pub topic: String,
    /// Permit publishing to this exact topic, including a Last Will.
    pub allow_publish: bool,
    /// Permit this exact subscription filter.
    pub allow_subscribe: bool,
}

#[derive(Debug, Default)]
pub(crate) struct TopicAcl {
    publish: HashMap<String, HashSet<String>>,
    subscribe: HashMap<String, HashSet<String>>,
}

impl TopicAcl {
    pub(crate) fn build(rules: Vec<TopicRule>) -> Result<Self, FacadeError> {
        if rules.len() > MAX_ACL_RULES {
            return Err(FacadeError::Broker("topic ACL exceeds 4096 rules".into()));
        }
        let mut acl = Self::default();
        for rule in rules {
            if rule.client_id.is_empty() || rule.client_id.len() > u16::MAX as usize {
                return Err(FacadeError::Broker(
                    "topic ACL client ID must be nonempty and fit MQTT's length limit".into(),
                ));
            }
            if !rule.allow_publish && !rule.allow_subscribe {
                return Err(FacadeError::Broker(
                    "topic ACL rule grants no action".into(),
                ));
            }
            if rule.allow_publish && !mqtt_client::protocol::topic::is_valid_topic_name(&rule.topic)
            {
                return Err(FacadeError::Broker(
                    "invalid topic ACL publish topic".into(),
                ));
            }
            if rule.allow_subscribe
                && (!mqtt_client::protocol::topic::is_valid_filter(&rule.topic)
                    || rule.topic.starts_with("$share/"))
            {
                return Err(FacadeError::Broker("invalid topic ACL subscription filter (use the inner filter for shared subscriptions)".into()));
            }
            if rule.allow_publish {
                acl.publish
                    .entry(rule.client_id.clone())
                    .or_default()
                    .insert(rule.topic.clone());
            }
            if rule.allow_subscribe {
                acl.subscribe
                    .entry(rule.client_id)
                    .or_default()
                    .insert(rule.topic);
            }
        }
        Ok(acl)
    }
}

impl mqtt_broker::MqttAuthorizer for TopicAcl {
    fn authorize(
        &self,
        client_id: String,
        action: mqtt_broker::TopicAction,
        topic: String,
    ) -> bool {
        let map = match action {
            mqtt_broker::TopicAction::Publish => &self.publish,
            mqtt_broker::TopicAction::Subscribe => &self.subscribe,
        };
        map.get(&client_id)
            .is_some_and(|topics| topics.contains(&topic))
    }
}
