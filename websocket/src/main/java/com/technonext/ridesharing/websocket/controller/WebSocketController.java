package com.technonext.ridesharing.websocket.controller;

import com.technonext.ridesharing.websocket.model.dto.UserConnectionDTO;
import com.technonext.ridesharing.websocket.model.dto.WebSocketMessage;
import com.technonext.ridesharing.websocket.service.MessageRoutingService;
import com.technonext.ridesharing.websocket.service.WebSocketSessionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.handler.annotation.DestinationVariable;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.simp.SimpMessageHeaderAccessor;
import org.springframework.messaging.simp.annotation.SubscribeMapping;
import org.springframework.stereotype.Controller;

import java.time.LocalDateTime;
import java.util.Map;

@Controller
@RequiredArgsConstructor
@Slf4j
public class WebSocketController {

    private final WebSocketSessionService sessionService;
    private final MessageRoutingService messageRoutingService;

    /**
     * Handle driver bid submission from WebSocket
     */
    @MessageMapping("/bid/submit")
    public void submitBid(@Payload Map<String, Object> bidData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📤 Received bid submission via WebSocket - userId: {}, sessionId: {}", userId, sessionId);

            if (!"DRIVER".equals(userType)) {
                log.warn("❌ Non-driver attempted to submit bid - userId: {}, userType: {}", userId, userType);
                return;
            }

            // Add user context to bid data
            bidData.put("driverId", userId);
            bidData.put("submissionTime", LocalDateTime.now().toString());

            // Route to bidding service via Kafka
            messageRoutingService.routeDriverBidSubmission(bidData);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error processing bid submission", e);
        }
    }

    /**
     * Handle rider driver selection from WebSocket
     */
    @MessageMapping("/bid/select")
    public void selectDriver(@Payload Map<String, Object> selectionData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📤 Received driver selection via WebSocket - userId: {}, sessionId: {}", userId, sessionId);

            if (!"RIDER".equals(userType)) {
                log.warn("❌ Non-rider attempted to select driver - userId: {}, userType: {}", userId, userType);
                return;
            }

            // Add user context to selection data
            selectionData.put("riderId", userId);
            selectionData.put("selectionTime", LocalDateTime.now().toString());

            // Route to bidding service via Kafka
            messageRoutingService.routeRiderDriverSelection(selectionData);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error processing driver selection", e);
        }
    }

    /**
     * Handle counter bid from rider
     */
    @MessageMapping("/bid/counter")
    public void submitCounterBid(@Payload Map<String, Object> counterBidData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📤 Received counter bid via WebSocket - userId: {}, sessionId: {}", userId, sessionId);

            if (!"RIDER".equals(userType)) {
                log.warn("❌ Non-rider attempted to submit counter bid - userId: {}, userType: {}", userId, userType);
                return;
            }

            // Add user context
            counterBidData.put("riderId", userId);
            counterBidData.put("counterBidTime", LocalDateTime.now().toString());

            // Route to bidding service via Kafka
            messageRoutingService.routeRiderCounterBid(counterBidData);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error processing counter bid", e);
        }
    }

    /**
     * Handle driver location updates
     */
    @MessageMapping("/location/update")
    public void updateLocation(@Payload Map<String, Object> locationData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.debug("📍 Received location update via WebSocket - userId: {}", userId);

            if (!"DRIVER".equals(userType)) {
                log.warn("❌ Non-driver attempted to update location - userId: {}, userType: {}", userId, userType);
                return;
            }

            // Add user context
            locationData.put("driverId", userId);
            locationData.put("updateTime", LocalDateTime.now().toString());

            // Route to bidding service via Kafka (if there's an active bidding)
            String biddingId = (String) locationData.get("biddingId");
            if (biddingId != null && !biddingId.trim().isEmpty()) {
                messageRoutingService.routeDriverLocationUpdate(locationData);
            }

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error processing location update", e);
        }
    }

    /**
     * Handle heartbeat/ping messages
     */
    @MessageMapping("/ping")
    @SendTo("/topic/pong")
    public Map<String, Object> handlePing(@Payload Map<String, Object> pingData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");

            sessionService.updateLastActivity(sessionId);

            return Map.of(
                "type", "pong",
                "userId", userId,
                "timestamp", LocalDateTime.now().toString(),
                "serverTime", System.currentTimeMillis()
            );

        } catch (Exception e) {
            log.error("❌ Error processing ping", e);
            return Map.of("type", "error", "message", "Failed to process ping");
        }
    }

    /**
     * Handle subscription to rider channel
     */
    @SubscribeMapping("/topic/rider/{userId}")
    public void subscribeToRiderChannel(@DestinationVariable String userId, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String authenticatedUserId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📺 Rider subscription request - sessionId: {}, userId: {}, authenticatedUserId: {}",
                sessionId, userId, authenticatedUserId);

            // Validate that user can only subscribe to their own channel
            if (!userId.equals(authenticatedUserId) || !"RIDER".equals(userType)) {
                log.warn("❌ Unauthorized rider subscription attempt - userId: {}, authenticatedUserId: {}, userType: {}",
                    userId, authenticatedUserId, userType);
                return;
            }

            sessionService.addSubscription(sessionId, "/topic/rider/" + userId);

        } catch (Exception e) {
            log.error("❌ Error handling rider subscription", e);
        }
    }

    /**
     * Handle subscription to driver channel
     */
    @SubscribeMapping("/topic/driver/{userId}")
    public void subscribeToDriverChannel(@DestinationVariable String userId, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String authenticatedUserId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📺 Driver subscription request - sessionId: {}, userId: {}, authenticatedUserId: {}",
                sessionId, userId, authenticatedUserId);

            // Validate that user can only subscribe to their own channel
            if (!userId.equals(authenticatedUserId) || !"DRIVER".equals(userType)) {
                log.warn("❌ Unauthorized driver subscription attempt - userId: {}, authenticatedUserId: {}, userType: {}",
                    userId, authenticatedUserId, userType);
                return;
            }

            sessionService.addSubscription(sessionId, "/topic/driver/" + userId);

        } catch (Exception e) {
            log.error("❌ Error handling driver subscription", e);
        }
    }

    /**
     * Handle subscription to bidding-specific channels
     */
    @SubscribeMapping("/topic/bidding/{biddingId}")
    public void subscribeToBiddingChannel(@DestinationVariable String biddingId, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");
            String userType = (String) headerAccessor.getSessionAttributes().get("userType");

            log.info("📺 Bidding subscription request - sessionId: {}, userId: {}, biddingId: {}",
                sessionId, userId, biddingId);

            // Add user to bidding participants
            sessionService.addToBiddingParticipants(biddingId, userId);
            sessionService.addSubscription(sessionId, "/topic/bidding/" + biddingId);

        } catch (Exception e) {
            log.error("❌ Error handling bidding subscription", e);
        }
    }

    /**
     * Handle general error messages
     */
    @MessageMapping("/error")
    public void handleError(@Payload Map<String, Object> errorData, SimpMessageHeaderAccessor headerAccessor) {
        try {
            String sessionId = headerAccessor.getSessionId();
            String userId = (String) headerAccessor.getSessionAttributes().get("userId");

            log.warn("⚠️ WebSocket error reported - userId: {}, sessionId: {}, error: {}",
                userId, sessionId, errorData);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error processing error message", e);
        }
    }
}