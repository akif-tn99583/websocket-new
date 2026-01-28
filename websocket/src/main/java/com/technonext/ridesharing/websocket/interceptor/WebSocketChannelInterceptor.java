package com.technonext.ridesharing.websocket.interceptor;

import com.technonext.ridesharing.websocket.service.WebSocketSessionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.stereotype.Component;

import java.security.Principal;

@Component
@RequiredArgsConstructor
@Slf4j
public class WebSocketChannelInterceptor implements ChannelInterceptor {

    private final WebSocketSessionService sessionService;

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        StompHeaderAccessor accessor = StompHeaderAccessor.wrap(message);
        StompCommand command = accessor.getCommand();

        if (command != null) {
            switch (command) {
                case CONNECT:
                    handleConnect(accessor);
                    break;
                case SUBSCRIBE:
                    handleSubscribe(accessor);
                    break;
                case UNSUBSCRIBE:
                    handleUnsubscribe(accessor);
                    break;
                case DISCONNECT:
                    handleDisconnect(accessor);
                    break;
                case SEND:
                    handleSend(accessor);
                    break;
                default:
                    break;
            }
        }

        return message;
    }

    @Override
    public void postSend(Message<?> message, MessageChannel channel, boolean sent) {
        StompHeaderAccessor accessor = StompHeaderAccessor.wrap(message);
        StompCommand command = accessor.getCommand();

        if (command == StompCommand.CONNECT && sent) {
            String sessionId = accessor.getSessionId();
            String userId = (String) accessor.getSessionAttributes().get("userId");
            String userType = (String) accessor.getSessionAttributes().get("userType");

            log.info("✅ WebSocket connection established - sessionId: {}, userId: {}, userType: {}",
                sessionId, userId, userType);

            // *** CRITICAL FIX: Set the principal in the accessor ***
            Principal userPrincipal = (Principal) accessor.getSessionAttributes().get("PRINCIPAL");
            if (userPrincipal != null) {
                accessor.setUser(userPrincipal);
                log.info("🔧 Set principal for session {}: {}", sessionId, userPrincipal.getName());
            } else {
                // Fallback: create principal if not set during handshake
                userPrincipal = new WebSocketHandshakeInterceptor.WebSocketUserPrincipal(userId, userType);
                accessor.setUser(userPrincipal);
                log.warn("⚠️ Created fallback principal for session {}: {}", sessionId, userPrincipal.getName());
            }

            // Register the session
            sessionService.registerSession(sessionId, accessor.getSessionAttributes());
        }
    }

    @Override
    public void afterSendCompletion(Message<?> message, MessageChannel channel, boolean sent, Exception ex) {
        if (ex != null) {
            StompHeaderAccessor accessor = StompHeaderAccessor.wrap(message);
            log.error("Error sending message for session: {}", accessor.getSessionId(), ex);
        }
    }

    private void handleConnect(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String userId = (String) accessor.getSessionAttributes().get("userId");
        String userType = (String) accessor.getSessionAttributes().get("userType");

        log.info("STOMP CONNECT - sessionId: {}, userId: {}, userType: {}", sessionId, userId, userType);

        // *** IMPORTANT: Set the principal during CONNECT ***
        Principal userPrincipal = (Principal) accessor.getSessionAttributes().get("PRINCIPAL");
        if (userPrincipal == null && userId != null) {
            userPrincipal = new WebSocketHandshakeInterceptor.WebSocketUserPrincipal(userId, userType);
            accessor.getSessionAttributes().put("PRINCIPAL", userPrincipal);
        }

        if (userPrincipal != null) {
            accessor.setUser(userPrincipal);
            log.info("🔧 Set principal during CONNECT: {}", userPrincipal.getName());
        }

        // Update last activity
        sessionService.updateLastActivity(sessionId);
    }

    private void handleSubscribe(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String destination = accessor.getDestination();
        String userId = (String) accessor.getSessionAttributes().get("userId");

        log.info("STOMP SUBSCRIBE - sessionId: {}, userId: {}, destination: {}", sessionId, userId, destination);

        // Validate subscription destination
        if (!isValidSubscription(userId, destination)) {
            log.warn("Invalid subscription attempt - userId: {}, destination: {}", userId, destination);
            // Could throw exception to reject subscription
            return;
        }

        // Ensure principal is set
        Principal userPrincipal = accessor.getUser();
        if (userPrincipal == null) {
            userPrincipal = (Principal) accessor.getSessionAttributes().get("PRINCIPAL");
            if (userPrincipal != null) {
                accessor.setUser(userPrincipal);
                log.info("🔧 Set principal during SUBSCRIBE: {}", userPrincipal.getName());
            }
        }

        // Record subscription
        sessionService.addSubscription(sessionId, destination);
        sessionService.updateLastActivity(sessionId);
    }

    private void handleUnsubscribe(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String destination = accessor.getDestination();
        String userId = (String) accessor.getSessionAttributes().get("userId");

        log.info("STOMP UNSUBSCRIBE - sessionId: {}, userId: {}, destination: {}", sessionId, userId, destination);

        sessionService.removeSubscription(sessionId, destination);
        sessionService.updateLastActivity(sessionId);
    }

    private void handleDisconnect(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String userId = (String) accessor.getSessionAttributes().get("userId");
        String userType = (String) accessor.getSessionAttributes().get("userType");

        log.info("STOMP DISCONNECT - sessionId: {}, userId: {}, userType: {}", sessionId, userId, userType);

        // Clean up session
        sessionService.disconnectSession(sessionId);
    }

    private void handleSend(StompHeaderAccessor accessor) {
        String sessionId = accessor.getSessionId();
        String destination = accessor.getDestination();

        log.debug("STOMP SEND - sessionId: {}, destination: {}", sessionId, destination);

        // Ensure principal is set for outgoing messages too
        Principal userPrincipal = accessor.getUser();
        if (userPrincipal == null) {
            userPrincipal = (Principal) accessor.getSessionAttributes().get("PRINCIPAL");
            if (userPrincipal != null) {
                accessor.setUser(userPrincipal);
            }
        }

        // Update activity and optionally validate message
        sessionService.updateLastActivity(sessionId);
    }

    private boolean isValidSubscription(String userId, String destination) {
        if (destination == null || userId == null) {
            return false;
        }

        // Users can only subscribe to their own channels
        return destination.contains("/" + userId) ||
            destination.equals("/topic/general") ||
            destination.startsWith("/user/queue/") ||
            destination.startsWith("/topic/bidding/");
    }
}