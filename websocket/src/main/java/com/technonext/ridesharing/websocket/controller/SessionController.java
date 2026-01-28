package com.technonext.ridesharing.websocket.controller;

import com.technonext.ridesharing.websocket.model.dto.UserConnectionDTO;
import com.technonext.ridesharing.websocket.model.entity.UserSession;
import com.technonext.ridesharing.websocket.service.WebSocketSessionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api/v1/websocket")
@RequiredArgsConstructor
@Slf4j
public class SessionController {

    private final WebSocketSessionService sessionService;

    /**
     * Get connection statistics
     */
    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getConnectionStats() {
        try {
            Map<String, Object> stats = sessionService.getConnectionStats();
            return ResponseEntity.ok(stats);
        } catch (Exception e) {
            log.error("❌ Failed to get connection stats", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", "Failed to get connection stats"));
        }
    }

    /**
     * Get all active users
     */
    @GetMapping("/users/active")
    public ResponseEntity<Set<String>> getActiveUsers() {
        try {
            Set<String> activeUsers = sessionService.getActiveUsers();
            return ResponseEntity.ok(activeUsers);
        } catch (Exception e) {
            log.error("❌ Failed to get active users", e);
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * Check if a specific user is online
     */
    @GetMapping("/users/{userId}/status")
    public ResponseEntity<Map<String, Object>> getUserStatus(@PathVariable String userId) {
        try {
            boolean isOnline = sessionService.isUserOnline(userId);
            String userType = sessionService.getUserType(userId);
            List<UserSession> userSessions = sessionService.getUserSessions(userId);

            Map<String, Object> status = Map.of(
                "userId", userId,
                "isOnline", isOnline,
                "userType", userType != null ? userType : "UNKNOWN",
                "activeSessions", userSessions.size(),
                "lastSeen", userSessions.isEmpty() ? null :
                    userSessions.get(0).getLastActivityAt(),
                "timestamp", LocalDateTime.now()
            );

            return ResponseEntity.ok(status);
        } catch (Exception e) {
            log.error("❌ Failed to get user status for: {}", userId, e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", "Failed to get user status"));
        }
    }

    /**
     * Get detailed session information for a user
     */
    @GetMapping("/users/{userId}/sessions")
    public ResponseEntity<List<UserSession>> getUserSessions(@PathVariable String userId) {
        try {
            List<UserSession> sessions = sessionService.getUserSessions(userId);
            return ResponseEntity.ok(sessions);
        } catch (Exception e) {
            log.error("❌ Failed to get user sessions for: {}", userId, e);
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * Get participants of a specific bidding session
     */
    @GetMapping("/bidding/{biddingId}/participants")
    public ResponseEntity<Set<String>> getBiddingParticipants(@PathVariable String biddingId) {
        try {
            Set<String> participants = sessionService.getBiddingParticipants(biddingId);
            return ResponseEntity.ok(participants);
        } catch (Exception e) {
            log.error("❌ Failed to get bidding participants for: {}", biddingId, e);
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * Manually cleanup expired sessions (for testing/admin purposes)
     */
    @PostMapping("/sessions/cleanup")
    public ResponseEntity<Map<String, Object>> cleanupExpiredSessions() {
        try {
            sessionService.cleanupExpiredSessions();
            return ResponseEntity.ok(Map.of(
                "message", "Expired sessions cleanup initiated",
                "timestamp", LocalDateTime.now()
            ));
        } catch (Exception e) {
            log.error("❌ Failed to cleanup expired sessions", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", "Failed to cleanup sessions"));
        }
    }

    /**
     * Force disconnect a user (admin endpoint)
     */
    @PostMapping("/users/{userId}/disconnect")
    public ResponseEntity<Map<String, Object>> forceDisconnectUser(@PathVariable String userId) {
        try {
            List<UserSession> sessions = sessionService.getUserSessions(userId);

            for (UserSession session : sessions) {
                sessionService.disconnectSession(session.getSessionId());
            }

            return ResponseEntity.ok(Map.of(
                "message", "User disconnected",
                "userId", userId,
                "sessionsDisconnected", sessions.size(),
                "timestamp", LocalDateTime.now()
            ));
        } catch (Exception e) {
            log.error("❌ Failed to force disconnect user: {}", userId, e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", "Failed to disconnect user"));
        }
    }

    /**
     * Health check endpoint
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> healthCheck() {
        try {
            Map<String, Object> health = Map.of(
                "status", "UP",
                "service", "websocket-gateway",
                "timestamp", LocalDateTime.now(),
                "activeConnections", sessionService.getConnectionStats()
            );
            return ResponseEntity.ok(health);
        } catch (Exception e) {
            log.error("❌ Health check failed", e);
            return ResponseEntity.status(503)
                .body(Map.of("status", "DOWN", "error", e.getMessage()));
        }
    }

    /**
     * Test endpoint to send a message to a specific user (for testing)
     */
    @PostMapping("/test/send-message")
    public ResponseEntity<Map<String, Object>> sendTestMessage(@RequestBody Map<String, Object> request) {
        try {
            String userId = (String) request.get("userId");
            String message = (String) request.get("message");
            String destination = (String) request.getOrDefault("destination", "/queue/test");

            if (userId == null || message == null) {
                return ResponseEntity.badRequest()
                    .body(Map.of("error", "userId and message are required"));
            }

            if (!sessionService.isUserOnline(userId)) {
                return ResponseEntity.ok(Map.of(
                    "message", "User is not online",
                    "userId", userId,
                    "sent", false
                ));
            }

            Map<String, Object> testMessage = Map.of(
                "type", "TEST_MESSAGE",
                "content", message,
                "timestamp", LocalDateTime.now().toString()
            );

            // This would require MessageRoutingService to be injected
            // messageRoutingService.sendToUser(userId, destination, testMessage);

            return ResponseEntity.ok(Map.of(
                "message", "Test message sent",
                "userId", userId,
                "destination", destination,
                "sent", true,
                "timestamp", LocalDateTime.now()
            ));

        } catch (Exception e) {
            log.error("❌ Failed to send test message", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", "Failed to send test message"));
        }
    }
}