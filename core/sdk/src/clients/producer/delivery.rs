// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use iggy_common::{IggyError, IggyMessage, IggyMessageHeader, SendMessagesResponse};
use tokio::sync::oneshot;

type Outcome = Result<SendMessagesResponse, IggyError>;

/// The outcome of one admitted submission. Dropping it leaves delivery running.
///
/// A successful write can have an empty confirmation list. A failed write
/// returns only this submission's messages in [`IggyError::ProducerSendFailed`].
/// [`IggyError::BackgroundWorkerDisconnected`] leaves delivery unknown.
#[derive(Debug)]
#[must_use = "await the receipt to observe delivery"]
pub struct DeliveryReceipt(oneshot::Receiver<Outcome>);

impl Future for DeliveryReceipt {
    type Output = Outcome;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Outcome> {
        Pin::new(&mut self.0)
            .poll(context)
            .map(|result| result.unwrap_or(Err(IggyError::BackgroundWorkerDisconnected)))
    }
}

#[derive(Debug)]
pub struct Submission {
    pub(crate) start: usize,
    count: usize,
    sender: oneshot::Sender<Outcome>,
}

impl Submission {
    pub(crate) fn new(count: usize) -> (Self, DeliveryReceipt) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                start: 0,
                count,
                sender,
            },
            DeliveryReceipt(receiver),
        )
    }

    pub(crate) fn confirm(self, response: &SendMessagesResponse) {
        if self.sender.is_closed() {
            return;
        }
        let confirmation = response
            .confirmations
            .first()
            .cloned()
            .and_then(|mut confirmation| {
                confirmation.base_offset =
                    confirmation.base_offset.checked_add(self.start as u64)?;
                Some(confirmation)
            });
        drop(self.sender.send(Ok(SendMessagesResponse {
            confirmations: confirmation.into_iter().collect(),
        })));
    }

    pub(crate) fn fail(submissions: impl IntoIterator<Item = Self>, error: &IggyError) {
        for submission in submissions {
            if !submission.sender.is_closed() {
                let failure = submission.failure(error);
                drop(submission.sender.send(Err(failure)));
            }
        }
    }

    /// Narrows the error of a whole write to the messages of this submission.
    fn failure(&self, error: &IggyError) -> IggyError {
        let mut failure = error.clone();
        if let IggyError::ProducerSendFailed {
            failed, uncertain, ..
        } = &mut failure
        {
            *uncertain = uncertain.saturating_sub(self.start).min(self.count);
            // Never shares the list with the error callback, so the caller can take the
            // messages out of the `Arc`.
            let own = failed.iter().skip(self.start).take(self.count);
            *failed = Arc::new(own.map(copy_message).collect());
        }
        failure
    }
}

/// Copies the header and shares the payload buffers.
#[expect(
    clippy::unnecessary_struct_initialization,
    reason = "the header fields are Copy but the header itself cannot move out of a borrowed message"
)]
fn copy_message(message: &IggyMessage) -> IggyMessage {
    IggyMessage {
        header: IggyMessageHeader { ..message.header },
        payload: message.payload.clone(),
        user_headers: message.user_headers.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn given_a_lost_sender_when_awaiting_should_report_unknown_delivery() {
        let (submission, receipt) = Submission::new(1);
        drop(submission);
        assert!(matches!(
            receipt.await,
            Err(IggyError::BackgroundWorkerDisconnected)
        ));
    }

    #[tokio::test]
    async fn given_an_uncertain_write_when_merged_should_scope_messages_and_counts_to_each_receipt()
    {
        let (first, first_receipt) = Submission::new(2);
        let (mut last, last_receipt) = Submission::new(3);
        last.start = 3;
        let messages = ["a", "b", "gap", "d", "e", "f"];
        let error = IggyError::ProducerSendFailed {
            cause: Box::new(IggyError::OperationUncertain(42)),
            uncertain: 4,
            failed: Arc::new(messages.map(IggyMessage::from).into()),
            committed: Arc::default(),
            stream_name: "stream".into(),
            topic_name: "topic".into(),
        };
        Submission::fail([first, last], &error);
        for (receipt, expected, count) in [
            (first_receipt, &messages[..2], 2),
            (last_receipt, &messages[3..6], 1),
        ] {
            let Err(IggyError::ProducerSendFailed {
                cause,
                failed,
                uncertain,
                ..
            }) = receipt.await
            else {
                panic!()
            };
            assert_eq!(*cause, IggyError::OperationUncertain(42));
            assert_eq!(uncertain, count);
            assert!(
                failed
                    .iter()
                    .map(|msg| msg.payload.as_ref())
                    .eq(expected.iter().map(|text| text.as_bytes()))
            );
        }
    }
}
