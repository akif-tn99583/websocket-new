package com.technonext.ridesharing.websocket.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaMessageConsumer {

    private final MessageRoutingService messageRoutingService;
    private final WebSocketSessionService sessionService;

    /**
     * Listen for bid requests to drivers from bidding service
     */
    @KafkaListener(topics = "bid-request-to-drivers", groupId = "websocket-gateway-group")
    public void consumeBidRequestToDrivers(
        @Payload Map<String, Object> bidRequestData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
        @Header(KafkaHeaders.OFFSET) long offset,
        Acknowledgment acknowledgment) {

        log.info("🎯 Received bid request from topic='{}', partition={}, offset={}, biddingId='{}'",
            topic, partition, offset, bidRequestData.get("biddingId"));

        try {
            List<String> driverIds = (List<String>) bidRequestData.get("driverIds");
            String biddingId = (String) bidRequestData.get("biddingId");

            if (driverIds == null || driverIds.isEmpty()) {
                log.warn("⚠️ No driver IDs found in bid request for biddingId: {}", biddingId);
                acknowledgment.acknowledge();
                return;
            }

            // Send bid request to each online driver
            for (String driverId : driverIds) {
                try {
                    if (sessionService.isUserOnline(driverId)) {
                        messageRoutingService.sendBidRequestToDriver(driverId, bidRequestData);
                        sessionService.addToBiddingParticipants(biddingId, driverId);
                    } else {
                        log.info("📵 Driver {} is offline, skipping bid request", driverId);
                    }
                } catch (Exception e) {
                    log.error("❌ Failed to send bid request to driver: {}", driverId, e);
                }
            }

            acknowledgment.acknowledge();
            log.info("✅ Processed bid request for {} drivers in biddingId: {}", driverIds.size(), biddingId);

        } catch (Exception e) {
            log.error("❌ Error processing bid request to drivers", e);
            // Don't acknowledge - message will be retried
        }
    }

    /**
     * Listen for bidding started notifications for riders
     */
    @KafkaListener(topics = "bidding-started-for-rider", groupId = "websocket-gateway-group")
    public void consumeBiddingStartedForRider(
        @Payload Map<String, Object> biddingStartedData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("🚀 Received bidding started notification from topic='{}'", topic);

        try {
            String riderId = (String) biddingStartedData.get("riderId");
            String biddingId = (String) biddingStartedData.get("biddingId");

            if (sessionService.isUserOnline(riderId)) {
                Map<String, Object> message = Map.of(
                    "type", "BIDDING_STARTED",
                    "biddingId", biddingId,
                    "driversInvited", biddingStartedData.get("driversInvited"),
                    "timeoutSeconds", biddingStartedData.get("timeoutSeconds"),
                    "expiresAt", biddingStartedData.get("expiresAt"),
                    "autoAcceptEnabled", biddingStartedData.get("autoAcceptEnabled"),
                    "message", biddingStartedData.get("message")
                );

                messageRoutingService.sendToUser(riderId, "/queue/notifications", message);
                sessionService.addToBiddingParticipants(biddingId, riderId);

                log.info("✅ Sent bidding started notification to rider: {}", riderId);
            } else {
                log.info("📵 Rider {} is offline, cannot send bidding started notification", riderId);
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("❌ Error processing bidding started notification", e);
        }
    }

    /**
     * Listen for new bid notifications for riders
     */
    @KafkaListener(topics = "new-bid-received-for-rider", groupId = "websocket-gateway-group")
    public void consumeNewBidForRider(
        @Payload Map<String, Object> newBidData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("💰 Received new bid notification from topic='{}'", topic);

        try {
            String riderId = (String) newBidData.get("riderId");
            String biddingId = (String) newBidData.get("biddingId");

            if (sessionService.isUserOnline(riderId)) {
                messageRoutingService.sendNewBidToRider(riderId, newBidData);
                log.info("✅ Sent new bid notification to rider: {}", riderId);
            } else {
                log.info("📵 Rider {} is offline, cannot send new bid notification", riderId);
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("❌ Error processing new bid notification", e);
        }
    }

    /**
     * Listen for bid timeout warnings
     */
    @KafkaListener(topics = "bid-timeout-warning", groupId = "websocket-gateway-group")
    public void consumeBidTimeoutWarning(
        @Payload Map<String, Object> timeoutWarningData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("⏰ Received bid timeout warning from topic='{}'", topic);

        try {
            String recipientId = (String) timeoutWarningData.get("recipientId");
            String recipientType = (String) timeoutWarningData.get("recipientType");

            if (sessionService.isUserOnline(recipientId)) {
                messageRoutingService.sendTimeoutWarning(recipientId, recipientType, timeoutWarningData);
                log.info("✅ Sent timeout warning to {} {}", recipientType, recipientId);
            } else {
                log.info("📵 {} {} is offline, cannot send timeout warning", recipientType, recipientId);
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("❌ Error processing bid timeout warning", e);
        }
    }

    /**
     * Listen for bid completion notifications
     */
    @KafkaListener(topics = "bid-completed-notification", groupId = "websocket-gateway-group")
    public void consumeBidCompletedNotification(
        @Payload Map<String, Object> bidCompletedData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("🎉 Received bid completed notification from topic='{}'", topic);

        try {
            String biddingId = (String) bidCompletedData.get("biddingId");
            String riderId = (String) bidCompletedData.get("riderId");
            List<String> notifiedDriverIds = (List<String>) bidCompletedData.get("notifiedDriverIds");

            // Send to rider
            if (sessionService.isUserOnline(riderId)) {
                messageRoutingService.sendBidCompletionNotification(riderId, bidCompletedData);
            }

            // Send to all involved drivers
            if (notifiedDriverIds != null) {
                for (String driverId : notifiedDriverIds) {
                    if (sessionService.isUserOnline(driverId)) {
                        Map<String, Object> driverNotification = Map.of(
                            "type", "BID_COMPLETED",
                            "biddingId", biddingId,
                            "wasSelected", driverId.equals(bidCompletedData.get("selectedDriverId")),
                            "completionStatus", bidCompletedData.get("completionReason")
                        );
                        messageRoutingService.sendToUser(driverId, "/queue/notifications", driverNotification);
                    }
                }
            }

            // Broadcast to bidding channel
            messageRoutingService.broadcastToBiddingParticipants(biddingId, Map.of(
                "type", "BID_COMPLETED",
                "completionStatus", bidCompletedData.get("completionReason"),
                "selectedDriver", bidCompletedData.getOrDefault("selectedDriver", Map.of())
            ));

            acknowledgment.acknowledge();
            log.info("✅ Processed bid completion notification for biddingId: {}", biddingId);

        } catch (Exception e) {
            log.error("❌ Error processing bid completion notification", e);
        }
    }

    /**
     * Listen for auto-accept notifications
     */
    @KafkaListener(topics = "auto-accept-notification", groupId = "websocket-gateway-group")
    public void consumeAutoAcceptNotification(
        @Payload Map<String, Object> autoAcceptData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("🤖 Received auto-accept notification from topic='{}'", topic);

        try {
            String riderId = (String) autoAcceptData.get("riderId");
            String biddingId = (String) autoAcceptData.get("biddingId");

            if (sessionService.isUserOnline(riderId)) {
                Map<String, Object> message = Map.of(
                    "type", "AUTO_ACCEPT_NOTIFICATION",
                    "biddingId", biddingId,
                    "autoAccepted", autoAcceptData.get("autoAccepted"),
                    "selectedDriver", autoAcceptData.get("selectedDriver"),
                    "tripId", autoAcceptData.get("tripId"),
                    "autoAcceptedAt", autoAcceptData.get("autoAcceptedAt")
                );

                messageRoutingService.sendToUser(riderId, "/queue/notifications", message);
                log.info("✅ Sent auto-accept notification to rider: {}", riderId);
            } else {
                log.info("📵 Rider {} is offline, cannot send auto-accept notification", riderId);
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("❌ Error processing auto-accept notification", e);
        }
    }

    /**
     * Listen for bid cancellation notifications
     */
    @KafkaListener(topics = "bid-cancelled-notification", groupId = "websocket-gateway-group")
    public void consumeBidCancelledNotification(
        @Payload Map<String, Object> bidCancelledData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("❌ Received bid cancelled notification from topic='{}'", topic);

        try {
            String biddingId = (String) bidCancelledData.get("biddingId");
            String riderId = (String) bidCancelledData.get("riderId");
            List<String> affectedDriverIds = (List<String>) bidCancelledData.get("affectedDriverIds");

            Map<String, Object> cancellationMessage = Map.of(
                "type", "BID_CANCELLED",
                "biddingId", biddingId,
                "cancellationReason", bidCancelledData.get("cancellationReason"),
                "message", bidCancelledData.get("message"),
                "cancelledAt", bidCancelledData.get("cancelledAt")
            );

            // Send to rider
            if (sessionService.isUserOnline(riderId)) {
                messageRoutingService.sendToUser(riderId, "/queue/notifications", cancellationMessage);
            }

            // Send to all affected drivers
            if (affectedDriverIds != null) {
                for (String driverId : affectedDriverIds) {
                    if (sessionService.isUserOnline(driverId)) {
                        messageRoutingService.sendToUser(driverId, "/queue/notifications", cancellationMessage);
                    }
                }
            }

            // Broadcast to bidding channel
            messageRoutingService.broadcastToBiddingParticipants(biddingId, cancellationMessage);

            acknowledgment.acknowledge();
            log.info("✅ Processed bid cancellation notification for biddingId: {}", biddingId);

        } catch (Exception e) {
            log.error("❌ Error processing bid cancellation notification", e);
        }
    }

    /**
     * Listen for counter bid requests to drivers
     */
    @KafkaListener(topics = "counter-bid-request-to-driver", groupId = "websocket-gateway-group")
    public void consumeCounterBidRequestToDriver(
        @Payload Map<String, Object> counterBidRequestData,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        Acknowledgment acknowledgment) {

        log.info("🔄 Received counter bid request from topic='{}'", topic);

        try {
            String driverId = (String) counterBidRequestData.get("driverId");
            String biddingId = (String) counterBidRequestData.get("biddingId");

            if (sessionService.isUserOnline(driverId)) {
                Map<String, Object> message = Map.of(
                    "type", "COUNTER_BID_REQUEST",
                    "biddingId", biddingId,
                    "riderCounterOffer", counterBidRequestData.get("riderCounterOffer"),
                    "originalBid", counterBidRequestData.get("originalBid")
                );

                messageRoutingService.sendToUser(driverId, "/queue/counter-bids", message);
                log.info("✅ Sent counter bid request to driver: {}", driverId);
            } else {
                log.info("📵 Driver {} is offline, cannot send counter bid request", driverId);
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("❌ Error processing counter bid request", e);
        }
    }
}