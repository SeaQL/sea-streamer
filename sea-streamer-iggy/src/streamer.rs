use std::sync::Arc;

use iggy::prelude::{
    Client, CommitPolicy, MessageClient, PollOptions, StreamClient, StreamCreateOptions,
    TopicClient, TopicCreateOptions,
};
use sea_streamer_types::{StreamErr, StreamKey, StreamResult, Streamer, StreamerUri};

use crate::consumer::IggyConsumer;
use crate::error::IggyErr;
use crate::message::IggyMessage;
use crate::options::{
    IggyAutoCommit, IggyConnectOptions, IggyConsumerOptions, IggyPollingStrategy,
    IggyProducerOptions,
};
use crate::producer::IggyProducer;

#[derive(Debug, Clone)]
pub struct IggyStreamer {
    client: Arc<iggy::prelude::IggyClient>,
}

impl Streamer for IggyStreamer {
    type Error = IggyErr;
    type Producer = IggyProducer;
    type Consumer = IggyConsumer;
    type ConnectOptions = IggyConnectOptions;
    type ConsumerOptions = IggyConsumerOptions;
    type ProducerOptions = IggyProducerOptions;

    async fn connect(
        uri: StreamerUri,
        options: Self::ConnectOptions,
    ) -> StreamResult<Self, IggyErr> {
        let mut url = if let Some(node) = uri.nodes().first() {
            node.clone()
        } else {
            options
                .url()
                .parse()
                .map_err(|e| StreamErr::Connect(format!("Invalid URL: {e}")))?
        };

        if url.username().is_empty() {
            let _ = url.set_username(options.username());
            let _ = url.set_password(Some(options.password()));
        }

        let url = url.to_string();

        let client = iggy::prelude::IggyClient::from_connection_string(&url)
            .map_err(|e| StreamErr::Connect(format!("Iggy connect failed: {e}")))?;

        Client::connect(&client)
            .await
            .map_err(|e| StreamErr::Connect(format!("Iggy connect failed: {e}")))?;

        Ok(Self {
            client: Arc::new(client),
        })
    }

    async fn disconnect(self) -> StreamResult<(), IggyErr> {
        Client::shutdown(&*self.client)
            .await
            .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;
        Ok(())
    }

    async fn create_generic_producer(
        &self,
        options: Self::ProducerOptions,
    ) -> StreamResult<Self::Producer, IggyErr> {
        let stream_name = options
            .stream_name()
            .expect("stream name is required for Iggy producer")
            .to_owned();

        let stream_id: iggy::prelude::Identifier = stream_name
            .as_str()
            .try_into()
            .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;

        let client = self.client.as_ref();

        if options.create_stream_if_not_exists() {
            let missing = StreamClient::get_stream(client, &stream_id)
                .await
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?
                .is_none();
            if missing {
                StreamClient::create_stream(
                    client,
                    stream_name.as_str(),
                    &StreamCreateOptions::default(),
                )
                .await
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;
            }
        }

        if options.create_topic_if_not_exists() {
            let Some(topic_name) = options.topic_name() else {
                return Ok(IggyProducer::new(self.client.clone(), stream_name));
            };
            let topic_name = topic_name.to_owned();

            let topic_id: iggy::prelude::Identifier = topic_name
                .as_str()
                .try_into()
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;

            let missing = TopicClient::get_topic(client, &stream_id, &topic_id)
                .await
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?
                .is_none();

            if missing {
                TopicClient::create_topic(
                    client,
                    &stream_id,
                    topic_name.as_str(),
                    &TopicCreateOptions {
                        partitions_count: Some(options.partitions_count()),
                        replication_factor: options.topic_replication_factor(),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;
            }
        }
        Ok(IggyProducer::new(self.client.clone(), stream_name))
    }

    async fn create_consumer(
        &self,
        streams: &[StreamKey],
        options: Self::ConsumerOptions,
    ) -> StreamResult<Self::Consumer, IggyErr> {
        let stream_name = if let Some(name) = options.stream_name() {
            name.to_owned()
        } else if let Some(first) = streams.first() {
            first.name().to_owned()
        } else {
            return Err(StreamErr::Backend(IggyErr::StreamTopicRequired));
        };

        let topic_name = if let Some(name) = options.topic_name() {
            name.to_owned()
        } else if streams.len() >= 2 {
            streams[1].name().to_owned()
        } else if let Some(first) = streams.first() {
            first.name().to_owned()
        } else {
            return Err(StreamErr::Backend(IggyErr::StreamTopicRequired));
        };

        let (sender, receiver) = flume::bounded(1024);
        let client = self.client.clone();
        let polling_interval_ms = options.polling_interval_ms();
        let commit = match options.auto_commit() {
            IggyAutoCommit::AfterPolling | IggyAutoCommit::IntervalOrAfterPolling(_) => {
                CommitPolicy::OnRead
            }
            IggyAutoCommit::Disabled | IggyAutoCommit::Interval(_) => CommitPolicy::Manual,
        };
        let poll_options = PollOptions {
            count: options.batch_size(),
            commit,
            ..Default::default()
        };
        let polling_strategy = match options.polling_strategy() {
            IggyPollingStrategy::Offset(v) => iggy::prelude::PollingStrategy::offset(*v),
            IggyPollingStrategy::Timestamp(v) => {
                iggy::prelude::PollingStrategy::timestamp((*v).into())
            }
            IggyPollingStrategy::First => iggy::prelude::PollingStrategy::first(),
            IggyPollingStrategy::Last => iggy::prelude::PollingStrategy::last(),
            IggyPollingStrategy::Next => iggy::prelude::PollingStrategy::next(),
        };
        let consumer_name = options.consumer_name().map(ToOwned::to_owned);
        let handle = Arc::new(());
        let weak = Arc::downgrade(&handle);

        tokio::spawn(async move {
            let Ok(stream_id): Result<iggy::prelude::Identifier, _> =
                stream_name.as_str().try_into()
            else {
                let _ = sender.send(Err(StreamErr::Backend(IggyErr::Generic(format!(
                    "invalid stream name: {stream_name}"
                )))));
                return;
            };
            let Ok(topic_id): Result<iggy::prelude::Identifier, _> = topic_name.as_str().try_into()
            else {
                let _ = sender.send(Err(StreamErr::Backend(IggyErr::Generic(format!(
                    "invalid topic name: {topic_name}"
                )))));
                return;
            };

            let consumer = if let Some(name) = &consumer_name {
                let Ok(id) = name.as_str().try_into() else {
                    let _ = sender.send(Err(StreamErr::Backend(IggyErr::Generic(format!(
                        "invalid consumer name: {name}"
                    )))));
                    return;
                };
                iggy::prelude::Consumer::new(id)
            } else {
                iggy::prelude::Consumer::default()
            };
            let interval = std::time::Duration::from_millis(polling_interval_ms);

            loop {
                if weak.upgrade().is_none() {
                    break;
                }

                let poll_result = MessageClient::poll_messages(
                    &*client,
                    &stream_id,
                    &topic_id,
                    0,
                    &consumer,
                    &polling_strategy,
                    poll_options,
                )
                .await;

                match poll_result {
                    Ok(polled) => {
                        for msg in polled.messages {
                            let payload = msg.payload.to_vec();
                            let Ok(stream_key) = StreamKey::new(&topic_name) else {
                                continue;
                            };
                            let iggy_msg = IggyMessage::new(
                                stream_key,
                                sea_streamer_types::ShardId::new(0),
                                msg.header.offset,
                                sea_streamer_types::Timestamp::now_utc(),
                                payload,
                            );
                            if sender.send(Ok(iggy_msg)).is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("Iggy poll error: {e}");
                    }
                }

                tokio::time::sleep(interval).await;
            }
        });

        Ok(IggyConsumer::new(receiver, handle))
    }
}
