package com.technonext.ridesharing.websocket.model.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserConnectionDTO {

    private String userId;
    private String userType; // RIDER or DRIVER
    private String socketId;
    private String deviceId;
    private boolean isConnected;
    private LocalDateTime connectedAt;
    private LocalDateTime lastSeenAt;
    private String status; // ONLINE, OFFLINE, IDLE

    // Connection request data
    private String authToken;
    private String deviceInfo;
    private String appVersion;
    private Double latitude;
    private Double longitude;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class ConnectionRequest {
    private String userId;
    private String userType;
    private String authToken;
    private String deviceId;
    private String deviceInfo;
    private String appVersion;
    private Double latitude;
    private Double longitude;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class ConnectionResponse {
    private boolean success;
    private String socketId;
    private String message;
    private String connectionId;
    private LocalDateTime connectedAt;
    private int heartbeatInterval; // seconds
}