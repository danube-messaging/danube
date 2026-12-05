use crate::{
    errors::{DanubeError, Result},
    health_check::HealthCheckHandle,
    retry_manager::{status_to_danube_error, RetryManager},
    ConsumerOptions, DanubeClient, InitialPosition, SubType,
};

use tracing::warn;

use danube_core::message::MessageID;
use danube_core::proto::{
    consumer_service_client::ConsumerServiceClient, health_check_request::ClientType, AckRequest,
    AckResponse, CancelTaskTreeRequest, CancelTaskTreeResponse, CloseConsumerRequest,
    ConsumerRequest, ExtendVisibilityRequest, ExtendVisibilityResponse, NackRequest, NackResponse,
    ReceiveRequest, ReportProgressRequest, ReportProgressResponse, StreamMessage,
};

use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio_stream::Stream;
use tonic::{transport::Uri, Status};

/// Connection state for a topic consumer.
#[derive(Debug)]
enum ConsumerState {
    Disconnected,
    Ready {
        stream_client: ConsumerServiceClient<tonic::transport::Channel>,
        consumer_id: u64,
    },
}

/// Represents a Consumer
#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct TopicConsumer {
    // the Danube client
    client: DanubeClient,
    // the topic name, from where the messages are consumed
    topic_name: String,
    // the name of the Consumer
    consumer_name: String,
    // the name of the subscription the consumer is attached to
    subscription: String,
    // the type of the subscription, that can be Shared and Exclusive
    subscription_type: SubType,
    // key filter patterns for KeyShared subscriptions
    key_filters: Vec<String>,
    // where a new subscription starts reading
    initial_position: InitialPosition,
    // other configurable options for the consumer
    consumer_options: ConsumerOptions,
    // unique identifier for every request sent by consumer
    request_id: AtomicU64,
    // connection state: Disconnected or Ready with stream_client + consumer_id
    state: ConsumerState,
    // the internal broker identity URI (used for routing metadata)
    broker_addr: Uri,
    // the client-facing connect URI (may be proxy)
    connect_url: Uri,
    // whether connection goes through a proxy
    proxy: bool,
    // stop_signal received from broker, should close the consumer
    pub(crate) stop_signal: Arc<AtomicBool>,
    // health-check task of the current registration; replaced on resubscribe
    health_check: Option<HealthCheckHandle>,
    // unified reconnection manager
    retry_manager: RetryManager,
}

impl TopicConsumer {
    pub(crate) fn new(
        client: DanubeClient,
        topic_name: String,
        consumer_name: String,
        subscription: String,
        sub_type: Option<SubType>,
        key_filters: Vec<String>,
        initial_position: InitialPosition,
        consumer_options: ConsumerOptions,
    ) -> Self {
        let subscription_type = sub_type.unwrap_or(SubType::Shared);

        let retry_manager = RetryManager::new(
            consumer_options.max_retries,
            consumer_options.base_backoff_ms,
            consumer_options.max_backoff_ms,
        );

        let broker_addr = client.uri.clone();
        let connect_url = broker_addr.clone();

        TopicConsumer {
            client,
            topic_name,
            consumer_name,
            subscription,
            subscription_type,
            key_filters,
            initial_position,
            consumer_options,
            request_id: AtomicU64::new(0),
            state: ConsumerState::Disconnected,
            broker_addr,
            connect_url,
            proxy: false,
            stop_signal: Arc::new(AtomicBool::new(false)),
            health_check: None,
            retry_manager,
        }
    }

    /// Signal this consumer to stop background activities (e.g., health checks)
    pub(crate) fn stop(&mut self) {
        self.stop_signal.store(true, Ordering::SeqCst);
        self.health_check = None;
    }

    /// Tell the broker this consumer is closed, so it is removed right away instead
    /// of expiring. Best effort, bounded by `timeout`: an older broker without the
    /// RPC (`Unimplemented`) or an unreachable one is ignored, since the broker
    /// removes the consumer on its own once it stops hearing from it.
    pub(crate) async fn close_on_broker(&mut self, timeout: std::time::Duration) {
        let (stream_client, consumer_id) = match &mut self.state {
            ConsumerState::Ready {
                stream_client,
                consumer_id,
            } => (stream_client, *consumer_id),
            ConsumerState::Disconnected => return,
        };
        let mut request = tonic::Request::new(CloseConsumerRequest {
            request_id: self.request_id.fetch_add(1, Ordering::SeqCst),
            consumer_id,
        });
        if RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url)
            .await
            .is_err()
        {
            return;
        }
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);
        match tokio::time::timeout(timeout, stream_client.close_consumer(request)).await {
            Ok(Ok(_)) => {}
            Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => {}
            Ok(Err(status)) => warn!(error = %status, "close consumer request failed"),
            Err(_) => warn!("close consumer request timed out"),
        }
        self.state = ConsumerState::Disconnected;
    }
    pub(crate) async fn subscribe(&mut self) -> Result<u64> {
        // Perform an initial topic lookup to discover the owning broker.
        // This sets broker_url, connect_url, and proxy flag so that
        // proxy routing headers are present from the very first RPC.
        self.lookup_new_broker().await;

        let mut attempts = 0;

        loop {
            match self.try_subscribe().await {
                Ok(consumer_id) => return Ok(consumer_id),
                Err(error) => {
                    if !self.retry_manager.is_retryable_error(&error) {
                        return Err(error);
                    }
                    attempts += 1;
                    if attempts > self.retry_manager.max_retries() {
                        return Err(error);
                    }
                    self.lookup_new_broker().await;
                    let backoff = self.retry_manager.calculate_backoff(attempts - 1);
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }

    /// Attempt a single subscribe RPC call: connect, register, and start health check.
    async fn try_subscribe(&mut self) -> Result<u64> {
        // Stop the previous registration's health checks before registering again.
        self.health_check = None;
        let mut stream_client = self.connect().await?;

        let consumer_request = ConsumerRequest {
            request_id: self.request_id.fetch_add(1, Ordering::SeqCst),
            topic_name: self.topic_name.clone(),
            consumer_name: self.consumer_name.clone(),
            subscription: self.subscription.clone(),
            subscription_type: self.subscription_type.clone() as i32,
            key_filters: self.key_filters.clone(),
            initial_position: self.initial_position.to_proto(),
        };

        let mut request = tonic::Request::new(consumer_request);
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        let response = stream_client
            .subscribe(request)
            .await
            .map_err(|status| {
                if status.code() == tonic::Code::AlreadyExists {
                    warn!("consumer already exists, not allowed to create the same consumer twice");
                }
                status_to_danube_error(status)
            })?
            .into_inner();

        // Start health check
        let stop_signal = Arc::clone(&self.stop_signal);
        self.health_check = self
            .client
            .health_check_service
            .start_health_check(
                &self.connect_url,
                &self.broker_addr,
                self.proxy,
                ClientType::Consumer,
                response.consumer_id,
                stop_signal,
            )
            .await
            .ok();

        // Transition to Ready state atomically
        self.state = ConsumerState::Ready {
            stream_client,
            consumer_id: response.consumer_id,
        };

        Ok(response.consumer_id)
    }

    /// Look up the current broker for this topic and update the connection target.
    async fn lookup_new_broker(&mut self) {
        if let Ok(broker_address) = self
            .client
            .lookup_service
            .handle_lookup(&self.connect_url, &self.topic_name)
            .await
        {
            self.broker_addr = broker_address.broker_url;
            self.connect_url = broker_address.connect_url;
            self.proxy = broker_address.proxy;
        }
    }

    // receive messages
    pub(crate) async fn receive(
        &mut self,
    ) -> Result<impl Stream<Item = std::result::Result<StreamMessage, Status>>> {
        let (stream_client, consumer_id) = match &mut self.state {
            ConsumerState::Ready {
                stream_client,
                consumer_id,
            } => (stream_client, *consumer_id),
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "Receive: consumer is not connected".into(),
                ));
            }
        };

        let receive_request = ReceiveRequest {
            request_id: self.request_id.fetch_add(1, Ordering::SeqCst),
            consumer_id,
        };

        let mut request = tonic::Request::new(receive_request);
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        let response = match stream_client.receive_messages(request).await {
            Ok(response) => response,
            Err(status) => {
                return Err(status_to_danube_error(status));
            }
        };
        Ok(response.into_inner())
    }

    pub(crate) async fn send_ack(
        &mut self,
        req_id: u64,
        msg_id: MessageID,
        subscription_name: &str,
    ) -> Result<AckResponse> {
        let stream_client = match &mut self.state {
            ConsumerState::Ready { stream_client, .. } => stream_client,
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "SendAck: consumer is not connected".into(),
                ));
            }
        };

        let ack_request = AckRequest {
            request_id: req_id,
            msg_id: Some(msg_id.into()),
            subscription_name: subscription_name.to_string(),
        };

        let mut request = tonic::Request::new(ack_request);
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        let response = match stream_client.ack(request).await {
            Ok(response) => response,
            Err(status) => {
                return Err(status_to_danube_error(status));
            }
        };
        Ok(response.into_inner())
    }

    pub(crate) async fn send_nack(
        &mut self,
        req_id: u64,
        msg_id: MessageID,
        subscription_name: &str,
        delay_ms: Option<u64>,
        reason: Option<String>,
    ) -> Result<NackResponse> {
        let stream_client = match &mut self.state {
            ConsumerState::Ready { stream_client, .. } => stream_client,
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "SendNack: consumer is not connected".into(),
                ));
            }
        };

        let nack_request = NackRequest {
            request_id: req_id,
            msg_id: Some(msg_id.into()),
            subscription_name: subscription_name.to_string(),
            delay_ms,
            reason,
        };

        let mut request = tonic::Request::new(nack_request);
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        let response = match stream_client.nack(request).await {
            Ok(response) => response,
            Err(status) => {
                return Err(status_to_danube_error(status));
            }
        };
        Ok(response.into_inner())
    }

    pub(crate) async fn send_extend_visibility(
        &mut self,
        req_id: u64,
        msg_id: MessageID,
        subscription_name: &str,
        extension_ms: u64,
    ) -> Result<ExtendVisibilityResponse> {
        let stream_client = match &mut self.state {
            ConsumerState::Ready { stream_client, .. } => stream_client,
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "ExtendVisibility: consumer is not connected".into(),
                ));
            }
        };

        let mut request = tonic::Request::new(ExtendVisibilityRequest {
            request_id: req_id,
            msg_id: Some(msg_id.into()),
            subscription_name: subscription_name.to_string(),
            extension_ms,
        });
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        match stream_client.extend_visibility(request).await {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err(status_to_danube_error(status)),
        }
    }

    pub(crate) async fn send_report_progress(
        &mut self,
        req_id: u64,
        msg_id: MessageID,
        subscription_name: &str,
        checkpoint: Vec<u8>,
        extension_ms: u64,
    ) -> Result<ReportProgressResponse> {
        let stream_client = match &mut self.state {
            ConsumerState::Ready { stream_client, .. } => stream_client,
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "ReportProgress: consumer is not connected".into(),
                ));
            }
        };

        let mut request = tonic::Request::new(ReportProgressRequest {
            request_id: req_id,
            msg_id: Some(msg_id.into()),
            subscription_name: subscription_name.to_string(),
            checkpoint,
            extension_ms,
        });
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        match stream_client.report_progress(request).await {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err(status_to_danube_error(status)),
        }
    }

    pub(crate) async fn send_cancel_task_tree(
        &mut self,
        req_id: u64,
        topic_name: &str,
        root_msg_id: &str,
        reason: Option<String>,
    ) -> Result<CancelTaskTreeResponse> {
        let stream_client = match &mut self.state {
            ConsumerState::Ready { stream_client, .. } => stream_client,
            ConsumerState::Disconnected => {
                return Err(DanubeError::Unrecoverable(
                    "CancelTaskTree: consumer is not connected".into(),
                ));
            }
        };

        let mut request = tonic::Request::new(CancelTaskTreeRequest {
            request_id: req_id,
            topic_name: topic_name.to_string(),
            root_msg_id: root_msg_id.to_string(),
            reason: reason.unwrap_or_default(),
        });
        RetryManager::insert_auth_token(&self.client, &mut request, &self.connect_url).await?;
        RetryManager::insert_proxy_header(&mut request, &self.broker_addr, self.proxy);

        match stream_client.cancel_task_tree(request).await {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => Err(status_to_danube_error(status)),
        }
    }

    pub(crate) fn get_topic_name(&self) -> &str {
        &self.topic_name
    }

    async fn connect(&self) -> Result<ConsumerServiceClient<tonic::transport::Channel>> {
        let grpc_cnx = self
            .client
            .cnx_manager
            .get_connection(&self.broker_addr, &self.connect_url)
            .await?;
        Ok(ConsumerServiceClient::new(grpc_cnx.grpc_cnx.clone()))
    }
}
