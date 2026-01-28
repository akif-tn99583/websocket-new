package com.technonext.ridesharing.websocket.handler;

import com.technonext.ridesharing.websocket.service.WebSocketSessionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.messaging.SessionConnectedEvent;
import org.springframework.web.socket.messaging.SessionDisconnectEvent;
import org.springframework.web.socket.messaging.SessionSubscribeEvent;
import org.springframework.web.socket.messaging.SessionUnsubscribeEvent;

import java.util.Map;

@Component
@RequiredArgsConstructor
@Slf4j
public class WebSocketEventHandler {

    private final WebSocketSessionService sessionService;

    @EventListener
    public void handleWebSocketConnectedEvent(SessionConnectedEvent event) {
        try {
            StompHeaderAccessor headerAccessor = StompHeaderAccessor.wrap(event.getMessage());
            String sessionId = headerAccessor.getSessionId();

            Map<String, Object> sessionAttrs = headerAccessor.getSessionAttributes();
            String userId = sessionAttrs != null ? (String) sessionAttrs.get("userId") : "UNKNOWN";
            String userType = sessionAttrs != null ? (String) sessionAttrs.get("userType") : "UNKNOWN";

            log.info("🔌 WebSocket CONNECTED - sessionId: {}, userId: {}, userType: {}",
                sessionId, userId, userType);

        } catch (Exception e) {
            log.error("❌ Error handling WebSocket connected event", e);
        }
    }

    @EventListener
    public void handleWebSocketDisconnectedEvent(SessionDisconnectEvent event) {
        try {
            StompHeaderAccessor headerAccessor = StompHeaderAccessor.wrap(event.getMessage());
            String sessionId = headerAccessor.getSessionId();

            Map<String, Object> sessionAttrs = headerAccessor.getSessionAttributes();
            String userId = sessionAttrs != null ? (String) sessionAttrs.get("userId") : "UNKNOWN";
            String userType = sessionAttrs != null ? (String) sessionAttrs.get("userType") : "UNKNOWN";

            log.info("🔌 WebSocket DISCONNECTED - sessionId: {}, userId: {}, userType: {}",
                sessionId, userId, userType);

            // Clean up session
            sessionService.disconnectSession(sessionId);

        } catch (Exception e) {
            log.error("❌ Error handling WebSocket disconnected event", e);
        }
    }

    @EventListener
    public void handleWebSocketSubscribeEvent(SessionSubscribeEvent event) {
        try {
            StompHeaderAccessor headerAccessor = StompHeaderAccessor.wrap(event.getMessage());
            String sessionId = headerAccessor.getSessionId();
            String destination = headerAccessor.getDestination();

            Map<String, Object> sessionAttrs = headerAccessor.getSessionAttributes();
            String userId = sessionAttrs != null ? (String) sessionAttrs.get("userId") : "UNKNOWN";

            log.debug("📺 WebSocket SUBSCRIBE - sessionId: {}, userId: {}, destination: {}",
                sessionId, userId, destination);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error handling WebSocket subscribe event", e);
        }
    }

    @EventListener
    public void handleWebSocketUnsubscribeEvent(SessionUnsubscribeEvent event) {
        try {
            StompHeaderAccessor headerAccessor = StompHeaderAccessor.wrap(event.getMessage());
            String sessionId = headerAccessor.getSessionId();
            String subscriptionId = headerAccessor.getSubscriptionId();

            Map<String, Object> sessionAttrs = headerAccessor.getSessionAttributes();
            String userId = sessionAttrs != null ? (String) sessionAttrs.get("userId") : "UNKNOWN";

            log.debug("📺 WebSocket UNSUBSCRIBE - sessionId: {}, userId: {}, subscriptionId: {}",
                sessionId, userId, subscriptionId);

            sessionService.updateLastActivity(sessionId);

        } catch (Exception e) {
            log.error("❌ Error handling WebSocket unsubscribe event", e);
        }
    }
}
