use crate::utils::get_random_id;
use crate::{
    broker_metrics::{BROKER_RPC_TOTAL, PRODUCER_SEND_LATENCY_MS, PRODUCER_SEND_TOTAL},
    broker_server::DanubeServerImpl,
    broker_service::BrokerService,
    topic::NotServedHere,
};
use danube_core::proto::{
    producer_service_server::ProducerService, DispatchStrategy as ProtoDispatchStrategy,
    MessageResponse, ProducerRequest, ProducerResponse, StreamMessage as ProtoStreamMessage,
};

use crate::security::authn::get_security_context;
use crate::security::authz::{enforce_authorization, Permission, Resource};
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::message::{MessageID, StreamMessage};
use metrics::{counter, histogram};
use std::time::Instant;
use tonic::{Request, Response, Status};
use tracing::{debug, info, trace, Level};

#[tonic::async_trait]
impl ProducerService for DanubeServerImpl {
    // CMD to create a new Producer
    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn create_producer(
        &self,
        request: Request<ProducerRequest>,
    ) -> Result<Response<ProducerResponse>, tonic::Status> {
        let security_context = get_security_context(&request)?;
        let mut req = request.into_inner();
        req.topic_name = crate::broker_service::normalize_topic_path(&req.topic_name)?;

        enforce_authorization(
            &security_context,
            &Resource::Topic(req.topic_name.clone()),
            Permission::Produce,
            &self.service.resources.security,
        )
        .await?;

        let config_dispatch_strategy: ConfigDispatchStrategy =
            ProtoDispatchStrategy::try_from(req.dispatch_strategy)
                .unwrap_or_default()
                .into();

        info!(
            producer_name = %req.producer_name,
            topic = %req.topic_name,
            dispatch_strategy = %config_dispatch_strategy,
            has_schema = req.schema_ref.is_some(),
            "received producer creation request"
        );
        let service = self.service.as_ref();

        let requested_strategy =
            <ProtoDispatchStrategy as core::convert::TryFrom<i32>>::try_from(req.dispatch_strategy)
                .ok();

        match service
            .get_topic(
                &req.topic_name,
                requested_strategy,
                req.schema_ref.clone(),
                true,
            )
            .await
        {
            Ok(_) => trace!(topic = %req.topic_name, "topic found for producer request"),
            Err(status) => {
                debug!(topic = %req.topic_name, error = %status.message(), "topic request failed");
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"create_producer", "result"=>"error").increment(1);
                return Err(status);
            }
        }

        // This check is on the local broker
        // If exist, the producer should be already created to the correct broker
        // as the above check with "get_topic" redirects the user to the broker that serve the topic
        //
        // should not throw an error here, even if the producer already exist,
        // as the server should handle producer reconnections and reuses gracefully
        if let Some(id) = service
            .check_if_producer_exist(&req.topic_name, &req.producer_name)
            .await
        {
            let response = ProducerResponse {
                request_id: req.request_id,
                producer_name: req.producer_name,
                producer_id: id,
            };

            return Ok(tonic::Response::new(response));
        }

        // Early policy check: max_producers_per_topic
        if let Some(topic) = service.topic_registry.get_topic(&req.topic_name) {
            if let Err(e) = topic.can_add_producer().await {
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"create_producer", "result"=>"error").increment(1);
                return Err(Status::resource_exhausted(e.to_string()));
            }
        }

        let new_producer_id = service
            .create_new_producer(
                &req.producer_name,
                get_random_id(),
                req.producer_access_mode,
                &req.topic_name,
            )
            .await
            .map_err(|err| {
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"create_producer", "result"=>"error").increment(1);
                Status::permission_denied(format!("Not able to create the Producer: {}", err))
            })?;

        info!(
            producer_id = %new_producer_id,
            producer_name = %req.producer_name,
            topic = %req.topic_name,
            "producer successfully created"
        );

        let response = ProducerResponse {
            request_id: req.request_id,
            producer_name: req.producer_name,
            producer_id: new_producer_id,
        };

        counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"create_producer", "result"=>"ok").increment(1);
        Ok(tonic::Response::new(response))
    }

    #[tracing::instrument(level = Level::INFO, skip_all)]
    async fn send_message(
        &self,
        request: Request<ProtoStreamMessage>,
    ) -> Result<Response<MessageResponse>, tonic::Status> {
        let _security_context = get_security_context(&request)?;
        let req = request.into_inner();
        let stream_message: StreamMessage = req.into();

        trace!(
            message_id = %stream_message.request_id,
            producer_id = %stream_message.msg_id.producer_id,
            "message received from producer"
        );

        // Get the start time before sending the message
        let start_time = Instant::now();

        let service = self.service.as_ref();

        // Fast-path authorization: verify the producer session is active and registered to this topic.
        // Full multi-scope RBAC authorization was already enforced at connection/creation time in `create_producer`.
        match service
            .topic_manager
            .producers
            .get_topic(stream_message.msg_id.producer_id)
        {
            Some(ref registered_topic) if registered_topic == &stream_message.msg_id.topic_name => {
                // Producer is valid and authorized for this topic
            }
            Some(_) => {
                let status = Status::permission_denied(format!(
                    "The producer with id {} is not authorized for topic {}",
                    stream_message.msg_id.producer_id, stream_message.msg_id.topic_name
                ));
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"send_message", "result"=>"error").increment(1);
                return Err(status);
            }
            None => {
                let status = unknown_producer(service, &stream_message.msg_id).await;
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"send_message", "result"=>"error").increment(1);
                return Err(status);
            }
        }

        let req_id = stream_message.request_id;
        let topic_name = stream_message.msg_id.topic_name.clone();

        // Early policy check: max_message_size
        if let Some(topic) = service.topic_registry.get_topic(&topic_name) {
            if let Err(e) = topic.validate_message_size(stream_message.payload.len()) {
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"send_message", "result"=>"error").increment(1);
                counter!(
                    PRODUCER_SEND_TOTAL.name,
                    "topic"=> topic_name.clone(),
                    "result"=> "error",
                    "error_code"=> "InvalidArgument"
                )
                .increment(1);
                return Err(Status::invalid_argument(e.to_string()));
            }
        }

        // Use async message publishing through the performance-enhanced pipeline
        service
            .publish_message_async(topic_name.clone(), stream_message)
            .await
            .map_err(|err| {
                // A schema rejection is the client's data, not its permissions.
                let (status, code) = if err
                    .downcast_ref::<danube_schema::SchemaValidationError>()
                    .is_some()
                {
                    (Status::invalid_argument(err.to_string()), "InvalidArgument")
                } else if err.downcast_ref::<NotServedHere>().is_some() {
                    (Status::unavailable(err.to_string()), "Unavailable")
                } else {
                    (
                        Status::permission_denied(format!("Unable to publish the message: {}", err)),
                        "PermissionDenied",
                    )
                };
                counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"send_message", "result"=>"error").increment(1);
                counter!(
                    PRODUCER_SEND_TOTAL.name,
                    "topic"=> topic_name.clone(),
                    "result"=> "error",
                    "error_code"=> code
                ).increment(1);
                status
            })?;

        // Measure the elapsed time in milliseconds
        let elapsed_ms = start_time.elapsed().as_secs_f64() * 1000.0;

        // Record the producer send latency (ms)
        histogram!(PRODUCER_SEND_LATENCY_MS.name, "topic"=> topic_name.clone()).record(elapsed_ms);

        let response = MessageResponse { request_id: req_id };
        counter!(BROKER_RPC_TOTAL.name, "service"=>"producer", "method"=>"send_message", "result"=>"ok").increment(1);
        counter!(
            PRODUCER_SEND_TOTAL.name,
            "topic"=> topic_name,
            "result"=> "ok",
            "error_code"=> "OK"
        )
        .increment(1);
        Ok(tonic::Response::new(response))
    }
}

/// This broker does not know the producer. When the topic still exists, it moved to
/// another broker: `Unavailable` makes clients look up the owner and connect again.
async fn unknown_producer(service: &BrokerService, msg_id: &MessageID) -> Status {
    let topic = &msg_id.topic_name;
    if service.topic_cluster.exists_topic_in_namespace(topic).await {
        return Status::unavailable(NotServedHere(topic.clone()).to_string());
    }
    Status::not_found(format!(
        "The producer with id {} does not exist",
        msg_id.producer_id
    ))
}
