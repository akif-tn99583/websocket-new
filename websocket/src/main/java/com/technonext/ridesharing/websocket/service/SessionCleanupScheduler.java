package com.technonext.ridesharing.websocket.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class SessionCleanupScheduler {

    private final WebSocketSessionService sessionService;

    /**
     * Clean up expired sessions every 2 minutes
     */
    @Scheduled(fixedDelay = 120000) // 2 minutes
    public void cleanupExpiredSessions() {
        try {
            log.debug("🧹 Starting expired session cleanup...");
            sessionService.cleanupExpiredSessions();
        } catch (Exception e) {
            log.error("❌ Error during scheduled session cleanup", e);
        }
    }

    /**
     * Log connection statistics every 5 minutes
     */
    @Scheduled(fixedDelay = 300000) // 5 minutes
    public void logConnectionStatistics() {
        try {
            var stats = sessionService.getConnectionStats();
            log.info("📊 WebSocket Connection Stats: {}", stats);
        } catch (Exception e) {
            log.error("❌ Error logging connection statistics", e);
        }
    }
}