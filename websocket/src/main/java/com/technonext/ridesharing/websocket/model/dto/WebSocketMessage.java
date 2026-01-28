package com.technonext.ridesharing.websocket.model.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class WebSocketMessage {

    private String messageId;
    private String type; // BID_REQUEST, NEW_BID, BID_TIMEOUT, etc.
    private String targetUserId;
    private String targetUserType; // RIDER or DRIVER
    private String biddingId;
    private Map<String, Object> payload;
    private String sourceService;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp;

    private int priority; // 1=HIGH, 2=MEDIUM, 3=LOW
    private boolean requiresAcknowledgment;
    private String channel; // /topic/rider/{userId} or /topic/driver/{driverId}

    public static WebSocketMessage createBidRequest(String targetUserId, String biddingId, Map<String, Object> payload) {
        return WebSocketMessage.builder()
            .messageId(java.util.UUID.randomUUID().toString())
            .type("BID_REQUEST")
            .targetUserId(targetUserId)
            .targetUserType("DRIVER")
            .biddingId(biddingId)
            .payload(payload)
            .sourceService("bidding-service")
            .timestamp(LocalDateTime.now())
            .priority(1)
            .requiresAcknowledgment(true)
            .channel("/topic/driver/" + targetUserId)
            .build();
    }

    public static WebSocketMessage createNewBidNotification(String targetUserId, String biddingId, Map<String, Object> payload) {
        return WebSocketMessage.builder()
            .messageId(java.util.UUID.randomUUID().toString())
            .type("NEW_BID_RECEIVED")
            .targetUserId(targetUserId)
            .targetUserType("RIDER")
            .biddingId(biddingId)
            .payload(payload)
            .sourceService("bidding-service")
            .timestamp(LocalDateTime.now())
            .priority(2)
            .requiresAcknowledgment(false)
            .channel("/topic/rider/" + targetUserId)
            .build();
    }

    public static WebSocketMessage createTimeoutWarning(String targetUserId, String userType, String biddingId,
                                                        Map<String, Object> payload) {
        return WebSocketMessage.builder()
            .messageId(java.util.UUID.randomUUID().toString())
            .type("BID_TIMEOUT_WARNING")
            .targetUserId(targetUserId)
            .targetUserType(userType)
            .biddingId(biddingId)
            .payload(payload)
            .sourceService("bidding-service")
            .timestamp(LocalDateTime.now())
            .priority(1)
            .requiresAcknowledgment(false)
            .channel("/topic/" + userType.toLowerCase() + "/" + targetUserId)
            .build();
    }
}