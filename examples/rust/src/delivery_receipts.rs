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

//! Submit interleaved keys while up to eight delivery receipts are outstanding.

use std::str::FromStr;

use futures_util::stream::{FuturesUnordered, StreamExt};
use iggy::prelude::*;

#[tokio::main]
#[expect(
    clippy::significant_drop_tightening,
    reason = "shutdown consumes the producer before the remaining receipts are awaited"
)]
async fn main() -> anyhow::Result<()> {
    let client = IggyClient::from_connection_string("iggy://iggy:iggy@localhost:8090")?;
    client.connect().await?;
    let producer = client
        .producer("receipts", "events")?
        .background(BackgroundConfig::builder().batch_length(4).build())
        .create_topic_if_not_exists(2, IggyExpiry::ServerDefault, MaxTopicSize::ServerDefault)
        .build();
    producer.init().await?;

    let mut pending = FuturesUnordered::new();
    let mut failed = false;
    for (sequence, key) in ["A", "A", "B", "A", "B", "B"]
        .into_iter()
        .cycle()
        .take(30)
        .enumerate()
    {
        let payload = format!("{key}-{sequence}");
        let message = IggyMessage::from_str(&payload)?;
        let receipt = match producer
            .submit(vec![message], Partitioning::messages_key_str(key)?)
            .await
        {
            Ok(receipt) => receipt,
            Err(error) => {
                eprintln!("{payload} admission failed: {error}");
                failed = true;
                break;
            }
        };
        pending.push(report(payload, receipt));
        if pending.len() == 8
            && let Some(success) = pending.next().await
        {
            failed |= !success;
        }
    }
    producer.shutdown().await;
    while let Some(success) = pending.next().await {
        failed |= !success;
    }
    anyhow::ensure!(!failed, "some submissions failed");
    Ok(())
}

async fn report(payload: String, receipt: DeliveryReceipt) -> bool {
    match receipt.await {
        Ok(response) => {
            if response.confirmations.is_empty() {
                println!("{payload} acknowledged without offset");
            }
            for confirmation in response.confirmations {
                println!(
                    "{payload} partition={} offset={}",
                    confirmation.partition_id, confirmation.base_offset
                );
            }
        }
        Err(IggyError::ProducerSendFailed {
            cause, uncertain, ..
        }) => {
            eprintln!("{payload} delivery failed ({uncertain} uncertain): {cause}");
            return false;
        }
        Err(error) => {
            eprintln!("{payload} {error}");
            return false;
        }
    }
    true
}
