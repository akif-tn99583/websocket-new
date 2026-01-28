package com.technonext.ridesharing.websocket.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.user.SimpUserRegistry;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageRoutingService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final SimpMessagingTemplate messagingTemplate;
    private final ObjectMapper objectMapper;
    private final WebSocketSessionService sessionService;
    private final SimpUserRegistry userRegistry; // Add this to check connected users

    // Kafka topic names - should match your bidding service
    private static final String DRIVER_BID_SUBMITTED_TOPIC = "driver-bid-submitted";
    private static final String RIDER_DRIVER_SELECTED_TOPIC = "rider-driver-selected";
    private static final String RIDER_COUNTER_BID_TOPIC = "rider-counter-bid-sent";
    private static final String DRIVER_LOCATION_UPDATE_TOPIC = "driver-location-updated";
    private static final String BIDDING_CANCELLED_TOPIC = "bidding-cancelled";
    private static final String RIDER_AUTO_ACCEPT_DISABLED_TOPIC = "rider-auto-accept-disabled";
    private static final String DRIVER_BID_WITHDRAWN_TOPIC = "driver-bid-withdrawn";

    /**
     * Route driver bid submission to bidding service via Kafka
     */
    public void routeDriverBidSubmission(Map<String, Object> bidData) {
        try {
            // Debug log to see what we received
            log.info("🔍 Received bid data: {}", bidData);

            // Handle both snake_case and camelCase field names
            String biddingId = (String) bidData.getOrDefault("biddingId", bidData.get("bidding_id"));
            String driverId = (String) bidData.get("driverId");
            Object proposedFare = bidData.getOrDefault("proposedFare", bidData.get("proposed_fare"));
            Object estimatedArrival = bidData.getOrDefault("estimatedArrivalMinutes", bidData.get("estimated_arrival_minutes"));
            Object latitude = bidData.get("latitude");
            Object longitude = bidData.get("longitude");

            // Validate required fields
            if (biddingId == null || driverId == null || proposedFare == null) {
                log.error("❌ Missing required fields in bid submission: biddingId={}, driverId={}, proposedFare={}",
                    biddingId, driverId, proposedFare);
                return;
            }

            // Transform to the format expected by bidding service using HashMap to allow nulls
            Map<String, Object> driverBidSubmission = new HashMap<>();
            driverBidSubmission.put("biddingId", biddingId);
            driverBidSubmission.put("driverId", driverId);

            Map<String, Object> driverBid = new HashMap<>();
            driverBid.put("proposedFare", proposedFare);
            driverBid.put("estimatedArrivalMinutes", estimatedArrival != null ? estimatedArrival : 10);
            driverBid.put("additionalServices", bidData.getOrDefault("additionalServices", "[]"));
            driverBid.put("driverMessage", bidData.getOrDefault("driverMessage", bidData.getOrDefault("driver_message", "")));
            driverBid.put("vehicleAmenities", bidData.getOrDefault("vehicleAmenities", "[]"));
            driverBidSubmission.put("driverBid", driverBid);

            Map<String, Object> driverLocation = new HashMap<>();
            driverLocation.put("latitude", latitude != null ? latitude : 23.8103);
            driverLocation.put("longitude", longitude != null ? longitude : 90.4125);
            driverLocation.put("updatedAt", LocalDateTime.now().toString());
            driverBidSubmission.put("driverLocation", driverLocation);

            driverBidSubmission.put("bidSubmissionTime", LocalDateTime.now().toString());

            driverId = (String) bidData.get("driverId");
            kafkaTemplate.send(DRIVER_BID_SUBMITTED_TOPIC, driverId, driverBidSubmission);

            log.info("📤 Routed driver bid submission to Kafka - driverId: {}, biddingId: {}",
                driverId, biddingId);

        } catch (Exception e) {
            log.error("❌ Failed to route driver bid submission", e);
        }
    }

    /**
     * Route rider driver selection to bidding service via Kafka
     */
    public void routeRiderDriverSelection(Map<String, Object> selectionData) {
        try {
            Map<String, Object> riderBidSelection = Map.of(
                "biddingId", selectionData.get("biddingId"),
                "riderId", selectionData.get("riderId"),
                "selectedDriverId", selectionData.get("selectedDriverId"),
                "selectionReason", selectionData.getOrDefault("selectionReason", "MANUAL_CHOICE"),
                "finalAgreedFare", selectionData.get("finalAgreedFare"),
                "specialInstructions", selectionData.getOrDefault("specialInstructions", ""),
                "paymentMethod", selectionData.getOrDefault("paymentMethod", "digital_wallet"),
                "selectedAt", LocalDateTime.now().toString()
            );

            String riderId = (String) selectionData.get("riderId");
            kafkaTemplate.send(RIDER_DRIVER_SELECTED_TOPIC, riderId, riderBidSelection);

            log.info("📤 Routed rider driver selection to Kafka - riderId: {}, selectedDriverId: {}, biddingId: {}",
                riderId, selectionData.get("selectedDriverId"), selectionData.get("biddingId"));

        } catch (Exception e) {
            log.error("❌ Failed to route rider driver selection", e);
        }
    }

    /**
     * Route rider counter bid to bidding service via Kafka
     */
    public void routeRiderCounterBid(Map<String, Object> counterBidData) {
        try {
            Map<String, Object> riderCounterBid = Map.of(
                "biddingId", counterBidData.get("biddingId"),
                "riderId", counterBidData.get("riderId"),
                "counterBidDetails", Map.of(
                    "targetDriverId", counterBidData.getOrDefault("targetDriverId", ""),
                    "counterFare", counterBidData.get("counterFare"),
                    "riderMessage", counterBidData.getOrDefault("riderMessage", ""),
                    "additionalRequests", counterBidData.getOrDefault("additionalRequests", "[]"),
                    "maxWaitTimeMinutes", counterBidData.getOrDefault("maxWaitTimeMinutes", 5)
                ),
                "counterBidType", counterBidData.getOrDefault("counterBidType", "TARGETED"),
                "counterBidExpirySeconds", counterBidData.getOrDefault("counterBidExpirySeconds", 30)
            );

            String riderId = (String) counterBidData.get("riderId");
            kafkaTemplate.send(RIDER_COUNTER_BID_TOPIC, riderId, riderCounterBid);

            log.info("📤 Routed rider counter bid to Kafka - riderId: {}, biddingId: {}",
                riderId, counterBidData.get("biddingId"));

        } catch (Exception e) {
            log.error("❌ Failed to route rider counter bid", e);
        }
    }

    /**
     * Route driver location update to bidding service via Kafka
     */
    public void routeDriverLocationUpdate(Map<String, Object> locationData) {
        try {
            Map<String, Object> driverLocationUpdate = Map.of(
                "biddingId", locationData.get("biddingId"),
                "driverId", locationData.get("driverId"),
                "latitude", locationData.get("latitude"),
                "longitude", locationData.get("longitude"),
                "updatedEta", locationData.getOrDefault("updatedEta", 0),
                "updatedAt", LocalDateTime.now().toString()
            );

            String driverId = (String) locationData.get("driverId");
            kafkaTemplate.send(DRIVER_LOCATION_UPDATE_TOPIC, driverId, driverLocationUpdate);

            log.debug("📍 Routed driver location update to Kafka - driverId: {}, biddingId: {}",
                driverId, locationData.get("biddingId"));

        } catch (Exception e) {
            log.error("❌ Failed to route driver location update", e);
        }
    }

    /**
     * Route bidding cancellation to bidding service via Kafka
     */
    public void routeBiddingCancellation(Map<String, Object> cancellationData) {
        try {
            Map<String, Object> bidCancellation = Map.of(
                "biddingId", cancellationData.get("biddingId"),
                "cancelledBy", cancellationData.get("cancelledBy"),
                "cancellationReason", cancellationData.get("cancellationReason"),
                "additionalNotes", cancellationData.getOrDefault("additionalNotes", "")
            );

            String cancelledBy = (String) cancellationData.get("cancelledBy");
            kafkaTemplate.send(BIDDING_CANCELLED_TOPIC, cancelledBy, bidCancellation);

            log.info("📤 Routed bidding cancellation to Kafka - cancelledBy: {}, biddingId: {}",
                cancelledBy, cancellationData.get("biddingId"));

        } catch (Exception e) {
            log.error("❌ Failed to route bidding cancellation", e);
        }
    }

    /**
     * Route driver bid withdrawal to bidding service via Kafka
     */
    public void routeDriverBidWithdrawal(Map<String, Object> withdrawalData) {
        try {
            Map<String, Object> driverBidWithdrawal = Map.of(
                "biddingId", withdrawalData.get("biddingId"),
                "driverId", withdrawalData.get("driverId"),
                "withdrawalReason", withdrawalData.get("withdrawalReason"),
                "message", withdrawalData.getOrDefault("message", ""),
                "withdrawnAt", LocalDateTime.now().toString()
            );

            String driverId = (String) withdrawalData.get("driverId");
            kafkaTemplate.send(DRIVER_BID_WITHDRAWN_TOPIC, driverId, driverBidWithdrawal);

            log.info("📤 Routed driver bid withdrawal to Kafka - driverId: {}, biddingId: {}",
                driverId, withdrawalData.get("biddingId"));

        } catch (Exception e) {
            log.error("❌ Failed to route driver bid withdrawal", e);
        }
    }

    /**
     * FIXED: Send message to specific user via WebSocket
     * This method now properly handles Spring WebSocket user destinations
     */
    public void sendToUser(String userId, String destination, Object message) {
        try {
            if (!sessionService.isUserOnline(userId)) {
                log.warn("⚠️ User {} is not online, cannot send WebSocket message", userId);
                return;
            }

            // Debug: Check if user is registered in Spring's user registry
            var springUser = userRegistry.getUser(userId);
            if (springUser == null) {
                log.warn("⚠️ User {} not found in Spring UserRegistry", userId);

                // Try alternative approach - send to topic with user ID
                String alternativeDestination = "/topic/user/" + userId + destination.replace("/queue", "");
                messagingTemplate.convertAndSend(alternativeDestination, message);
                log.info("📤 Sent via alternative topic: {}", alternativeDestination);
                return;
            }

            // Debug logging
            log.info("🔍 Sending to user: {}, destination: {}, SpringUser sessions: {}",
                userId, destination, springUser.getSessions().size());

            // Use Spring's convertAndSendToUser - this should work correctly
            messagingTemplate.convertAndSendToUser(userId, destination, message);
            log.debug("📤 Sent WebSocket message to user: {} at destination: {}", userId, destination);

        } catch (Exception e) {
            log.error("❌ Failed to send WebSocket message to user: {}", userId, e);

            // Fallback: try direct session targeting
            try {
                var userSessions = sessionService.getUserSessions(userId);
                for (var session : userSessions) {
                    String sessionDestination = "/topic/session/" + session.getSessionId() + destination;
                    messagingTemplate.convertAndSend(sessionDestination, message);
                    log.info("📤 Sent via session fallback: {}", sessionDestination);
                }
            } catch (Exception fallbackError) {
                log.error("❌ Fallback also failed", fallbackError);
            }
        }
    }

    /**
     * Send message to topic (broadcast)
     */
    public void sendToTopic(String topic, Object message) {
        try {
            messagingTemplate.convertAndSend(topic, message);
            log.debug("📤 Sent WebSocket message to topic: {}", topic);

        } catch (Exception e) {
            log.error("❌ Failed to send WebSocket message to topic: {}", topic, e);
        }
    }

    /**
     * FIXED: Send bid request notification to driver
     */
    public void sendBidRequestToDriver(String driverId, Map<String, Object> bidRequestData) {
        try {
            if (!sessionService.isUserOnline(driverId)) {
                log.warn("⚠️ Driver {} is not online for bid request", driverId);
                return;
            }

            String userType = sessionService.getUserType(driverId);
            if (!"DRIVER".equals(userType)) {
                log.warn("⚠️ User {} is not a driver, cannot send bid request", driverId);
                return;
            }

            Map<String, Object> message = Map.of(
                "type", "BID_REQUEST",
                "biddingId", bidRequestData.get("biddingId"),
                "tripDetails", bidRequestData.get("tripDetails"),
                "fareInfo", bidRequestData.get("fareInfo"),
                "bidConfig", bidRequestData.get("bidConfig"),
                "timestamp", LocalDateTime.now().toString()
            );

            // Use the correct destination format
            sendToUser(driverId, "/queue/bid-requests", message);
            log.info("📤 Sent bid request to driver: {}", driverId);

        } catch (Exception e) {
            log.error("❌ Failed to send bid request to driver: {}", driverId, e);
        }
    }

    /**
     * Send new bid notification to rider
     */
    public void sendNewBidToRider(String riderId, Map<String, Object> newBidData) {
        try {
            if (!sessionService.isUserOnline(riderId)) {
                log.warn("⚠️ Rider {} is not online for new bid notification", riderId);
                return;
            }

            String userType = sessionService.getUserType(riderId);
            if (!"RIDER".equals(userType)) {
                log.warn("⚠️ User {} is not a rider, cannot send new bid notification", riderId);
                return;
            }

            Map<String, Object> message = Map.of(
                "type", "NEW_BID_RECEIVED",
                "biddingId", newBidData.get("biddingId"),
                "newBid", newBidData.get("newBid"),
                "bidRank", newBidData.getOrDefault("bidRank", 1),
                "totalBids", newBidData.getOrDefault("totalBids", 1),
                "timestamp", LocalDateTime.now().toString()
            );

            sendToUser(riderId, "/queue/new-bids", message);
            log.info("📤 Sent new bid notification to rider: {}", riderId);

        } catch (Exception e) {
            log.error("❌ Failed to send new bid notification to rider: {}", riderId, e);
        }
    }

    /**
     * Send timeout warning to user
     */
    public void sendTimeoutWarning(String userId, String userType, Map<String, Object> warningData) {
        try {
            if (!sessionService.isUserOnline(userId)) {
                log.warn("⚠️ User {} is not online for timeout warning", userId);
                return;
            }

            Map<String, Object> message = Map.of(
                "type", "BID_TIMEOUT_WARNING",
                "biddingId", warningData.get("biddingId"),
                "secondsRemaining", warningData.get("secondsRemaining"),
                "message", warningData.get("message"),
                "timestamp", LocalDateTime.now().toString()
            );

            sendToUser(userId, "/queue/warnings", message);
            log.info("⏰ Sent timeout warning to {} {}: {} seconds remaining",
                userType, userId, warningData.get("secondsRemaining"));

        } catch (Exception e) {
            log.error("❌ Failed to send timeout warning to user: {}", userId, e);
        }
    }

    /**
     * Send bid completion notification
     */
    public void sendBidCompletionNotification(String userId, Map<String, Object> completionData) {
        try {
            if (!sessionService.isUserOnline(userId)) {
                log.warn("⚠️ User {} is not online for bid completion notification", userId);
                return;
            }

            Map<String, Object> message = Map.of(
                "type", "BID_COMPLETED",
                "biddingId", completionData.get("biddingId"),
                "completionStatus", completionData.get("completionStatus"),
                "selectedDriver", completionData.getOrDefault("selectedDriver", Map.of()),
                "timestamp", LocalDateTime.now().toString()
            );

            sendToUser(userId, "/queue/notifications", message);
            log.info("✅ Sent bid completion notification to user: {}", userId);

        } catch (Exception e) {
            log.error("❌ Failed to send bid completion notification to user: {}", userId, e);
        }
    }

    /**
     * Broadcast message to all participants of a bidding session
     */
    public void broadcastToBiddingParticipants(String biddingId, Map<String, Object> message) {
        try {
            var participants = sessionService.getBiddingParticipants(biddingId);
            if (participants == null || participants.isEmpty()) {
                log.warn("⚠️ No participants found for bidding: {}", biddingId);
                return;
            }

            message.put("timestamp", LocalDateTime.now().toString());
            String topic = "/topic/bidding/" + biddingId;

            sendToTopic(topic, message);
            log.info("📡 Broadcasted message to bidding {} participants: {}", biddingId, participants.size());

        } catch (Exception e) {
            log.error("❌ Failed to broadcast to bidding participants: {}", biddingId, e);
        }
    }
}