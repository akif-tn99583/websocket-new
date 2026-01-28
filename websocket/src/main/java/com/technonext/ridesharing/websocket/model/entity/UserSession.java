package com.technonext.ridesharing.websocket.model.entity;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.Set;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class UserSession {

    private String sessionId;
    private String userId;
    private String userType; // RIDER or DRIVER
    private String socketId;
    private String deviceId;
    private String ipAddress;
    private String userAgent;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime connectedAt;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime lastActivityAt;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime expiresAt;

    private boolean isActive;
    private Set<String> subscribedChannels;
    private String currentBiddingId;

    // Connection metadata
    private String connectionDetails;
    private int reconnectCount;
    private String lastPingAt;

    public boolean isExpired() {
        return expiresAt != null && LocalDateTime.now().isAfter(expiresAt);
    }

    public void updateLastActivity() {
        this.lastActivityAt = LocalDateTime.now();
        // Extend expiry by 10 minutes from last activity
        this.expiresAt = LocalDateTime.now().plusMinutes(10);
    }

    public void addSubscribedChannel(String channel) {
        if (subscribedChannels != null) {
            subscribedChannels.add(channel);
        }
    }

    public void removeSubscribedChannel(String channel) {
        if (subscribedChannels != null) {
            subscribedChannels.remove(channel);
        }
    }
}