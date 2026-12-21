use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll};

use iggy::prelude::MessageClient;
use sea_streamer_types::{
    Buffer, MessageHeader, Producer, Receipt, SeqNo, ShardId, StreamErr, StreamKey, StreamResult,
    Timestamp,
};
use tokio::sync::Mutex;

use crate::error::IggyErr;

#[derive(Clone)]
pub struct IggyProducer {
    client: Arc<Mutex<Arc<iggy::prelude::IggyClient>>>,
    stream_name: String,
    anchor: Option<StreamKey>,
}

impl std::fmt::Debug for IggyProducer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IggyProducer").finish()
    }
}

pub struct SendFuture {
    inner: Pin<Box<dyn Future<Output = StreamResult<Receipt, IggyErr>> + Send>>,
}

impl std::fmt::Debug for SendFuture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SendFuture").finish()
    }
}

impl IggyProducer {
    pub(crate) fn new(client: Arc<iggy::prelude::IggyClient>, stream_name: String) -> Self {
        Self {
            client: Arc::new(Mutex::new(client)),
            stream_name,
            anchor: None,
        }
    }
}

impl Producer for IggyProducer {
    type Error = IggyErr;
    type SendFuture = SendFuture;

    fn send_to<S: Buffer>(
        &self,
        stream: &StreamKey,
        payload: S,
    ) -> StreamResult<Self::SendFuture, IggyErr> {
        self.send_to_topic(None, stream, payload)
    }

    fn send_to_topic<S: Buffer>(
        &self,
        stream: Option<&StreamKey>,
        topic: &StreamKey,
        payload: S,
    ) -> StreamResult<Self::SendFuture, IggyErr> {
        let bytes = payload.into_bytes();
        let client = self.client.clone();
        let stream_name = stream.map_or_else(|| self.stream_name.clone(), |s| s.name().to_owned());

        let topic = Arc::new(topic.clone());

        Ok(SendFuture {
            inner: Box::pin(async move {
                let client = client.lock().await;

                let topic_id: iggy::prelude::Identifier = topic
                    .name()
                    .try_into()
                    .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;
                let stream_id: iggy::prelude::Identifier = stream_name
                    .as_str()
                    .try_into()
                    .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;

                let message = iggy::prelude::IggyMessage::builder()
                    .payload(bytes.into())
                    .build()
                    .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;

                MessageClient::send_messages(
                    &**client,
                    &stream_id,
                    &topic_id,
                    &iggy::prelude::Partitioning::balanced(),
                    &mut [message],
                )
                .await
                .map_err(|e| StreamErr::Backend(IggyErr::Client(e)))?;

                let header = MessageHeader::new(
                    StreamKey::from_str(&stream_name).map_err(StreamErr::StreamKeyErr)?,
                    ShardId::new(0),
                    SeqNo::default(),
                    Timestamp::now_utc(),
                );
                Ok(header)
            }),
        })
    }

    async fn end(self) -> StreamResult<(), IggyErr> {
        Ok(())
    }

    async fn flush(&mut self) -> StreamResult<(), IggyErr> {
        Ok(())
    }

    fn anchor(&mut self, stream: StreamKey) -> StreamResult<(), IggyErr> {
        if self.anchor.is_some() {
            return Err(StreamErr::AlreadyAnchored);
        }
        self.anchor = Some(stream);
        Ok(())
    }

    fn anchored(&self) -> StreamResult<&StreamKey, IggyErr> {
        let something = self.anchor.as_ref().ok_or_else(|| StreamErr::NotAnchored)?;
        Ok(something)
    }
}

impl Future for SendFuture {
    type Output = StreamResult<Receipt, IggyErr>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}
