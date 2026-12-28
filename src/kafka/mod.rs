// SPDX-License-Identifier: BUSL-1.1
// Copyright (c) 2026 HYPERI PTY LIMITED

//! Kafka transport adapters and topic resolution
//!
//! Uses scalo `KafkaTransport` for all Kafka operations.
//! The legacy direct-rdkafka consumer has been removed — all Kafka
//! interaction goes through the transport abstraction.

mod fetch;
pub mod transport;

use std::sync::Arc;

use bytes::Bytes;
use scalo::transport::KafkaToken;

use crate::buffer::KafkaOffset;

pub use fetch::Fetch;
pub use transport::{TransportAdapter, TransportBackend};

/// Kafka message with metadata
///
/// Uses `Arc<str>` for topic to enable zero-cost sharing with `KafkaOffset`.
/// The payload is a view into the transport's buffer for the whole received
/// batch, so anything that holds it past processing copies it out.
#[derive(Debug)]
pub struct KafkaMessage {
    pub payload: Bytes,
    pub topic: Arc<str>,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub timestamp_ms: Option<i64>,
    /// The token the Kafka receive handed out with this record, committed in
    /// place of one rebuilt from the offset. `None` off Kafka.
    pub token: Option<KafkaToken>,
}

impl KafkaMessage {
    /// The bytes the memory guard tracks for this record: its payload, the
    /// record itself and the key it owns.
    #[inline]
    #[must_use]
    pub fn admitted_bytes(&self) -> u64 {
        let key = self.key.as_ref().map_or(0, Vec::len);
        (self.payload.len() + size_of::<Self>() + key) as u64
    }

    /// Clone for moving into the pending-schema buffer.
    ///
    /// The parallel processor borrows the original `&KafkaMessage`; a message
    /// whose schema is missing must be owned by the buffer until its schema
    /// resolves. The payload is copied out, because a view would hold the
    /// whole received batch in memory for as long as the schema stays missing.
    #[must_use]
    pub fn clone_for_pending(&self) -> KafkaMessage {
        KafkaMessage {
            payload: Bytes::copy_from_slice(&self.payload),
            topic: Arc::clone(&self.topic),
            partition: self.partition,
            offset: self.offset,
            key: self.key.clone(),
            timestamp_ms: self.timestamp_ms,
            token: self.token.clone(),
        }
    }

    /// The offset to commit this record at, with the token its receive
    /// handed out.
    #[must_use]
    pub fn kafka_offset(&self) -> KafkaOffset {
        KafkaOffset {
            topic: Arc::clone(&self.topic),
            partition: self.partition,
            offset: self.offset,
            token: self.token.clone(),
        }
    }

    /// Where this record sits, as `topic=X partition=N offset=M`, for the
    /// log line that reports it dead-lettered.
    #[must_use]
    pub fn location(&self) -> String {
        format!(
            "topic={} partition={} offset={}",
            self.topic, self.partition, self.offset
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record read from `events`/2 at 40, its token's topic a separate
    /// allocation so a test can tell the token recv handed out from a rebuilt one.
    fn received() -> KafkaMessage {
        KafkaMessage {
            payload: Bytes::from_static(b"{}"),
            topic: Arc::from("events"),
            partition: 2,
            offset: 40,
            key: None,
            timestamp_ms: None,
            token: Some(KafkaToken::new(Arc::from("events"), 2, 40)),
        }
    }

    #[test]
    fn a_received_record_commits_with_the_token_recv_handed_out() {
        let message = received();
        let handed_out = message
            .token
            .clone()
            .expect("a received record has a token");
        for carried in [
            message.kafka_offset(),
            message.clone_for_pending().kafka_offset(),
        ] {
            let commit = carried.commit_token();
            assert_eq!(commit, handed_out);
            assert!(
                Arc::ptr_eq(&commit.topic, &handed_out.topic),
                "the commit rebuilt the token instead of passing recv's back"
            );
        }
    }

    #[test]
    fn a_record_with_no_token_commits_at_its_own_offset() {
        let message = KafkaMessage {
            token: None,
            ..received()
        };
        let commit = message.kafka_offset().commit_token();
        assert_eq!(commit, KafkaToken::new(Arc::from("events"), 2, 40));
        assert!(Arc::ptr_eq(&commit.topic, &message.topic));
    }
}
