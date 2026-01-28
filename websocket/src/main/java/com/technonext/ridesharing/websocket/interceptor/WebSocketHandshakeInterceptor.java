package com.technonext.ridesharing.websocket.interceptor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;

import jakarta.servlet.http.HttpServletRequest;
import java.security.Principal;
import java.util.Map;

@Component
@RequiredArgsConstructor
@Slf4j
public class WebSocketHandshakeInterceptor implements HandshakeInterceptor {

    @Override
    public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response,
                                   WebSocketHandler wsHandler, Map<String, Object> attributes) throws Exception {

        if (request instanceof ServletServerHttpRequest) {
            HttpServletRequest httpRequest = ((ServletServerHttpRequest) request).getServletRequest();

            // Extract connection parameters
            String userId = httpRequest.getParameter("userId");
            String userType = httpRequest.getParameter("userType");
            String authToken = httpRequest.getParameter("token");
            String deviceId = httpRequest.getParameter("deviceId");

            log.info("WebSocket handshake attempt - userId: {}, userType: {}, deviceId: {}",
                userId, userType, deviceId);

            // Validate required parameters
            if (userId == null || userId.trim().isEmpty()) {
                log.warn("WebSocket handshake rejected - missing userId");
                return false;
            }

            if (userType == null || (!userType.equals("RIDER") && !userType.equals("DRIVER"))) {
                log.warn("WebSocket handshake rejected - invalid userType: {}", userType);
                return false;
            }

            // TODO: Validate auth token with authentication service
            if (authToken == null || authToken.trim().isEmpty()) {
                log.warn("WebSocket handshake rejected - missing auth token for user: {}", userId);
                return false;
            }

            // *** CRITICAL FIX: Create and set a Principal for this user ***
            Principal userPrincipal = new WebSocketUserPrincipal(userId, userType);
            attributes.put("PRINCIPAL", userPrincipal);

            // Store connection info in session attributes
            attributes.put("userId", userId);
            attributes.put("userType", userType);
            attributes.put("authToken", authToken);
            attributes.put("deviceId", deviceId);
            attributes.put("ipAddress", getClientIpAddress(httpRequest));
            attributes.put("userAgent", httpRequest.getHeader("User-Agent"));
            attributes.put("connectTime", System.currentTimeMillis());

            log.info("✅ WebSocket handshake approved for user: {} ({}) with principal: {}",
                userId, userType, userPrincipal.getName());
            return true;
        }

        log.warn("WebSocket handshake rejected - invalid request type");
        return false;
    }

    @Override
    public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response,
                               WebSocketHandler wsHandler, Exception exception) {
        if (exception != null) {
            log.error("WebSocket handshake failed", exception);
        } else {
            log.debug("WebSocket handshake completed successfully");
        }
    }

    private String getClientIpAddress(HttpServletRequest request) {
        String xfHeader = request.getHeader("X-Forwarded-For");
        if (xfHeader == null) {
            return request.getRemoteAddr();
        }
        return xfHeader.split(",")[0].trim();
    }

    /**
     * Custom Principal implementation for WebSocket users
     */
    public static class WebSocketUserPrincipal implements Principal {
        private final String userId;
        private final String userType;

        public WebSocketUserPrincipal(String userId, String userType) {
            this.userId = userId;
            this.userType = userType;
        }

        @Override
        public String getName() {
            return userId;
        }

        public String getUserType() {
            return userType;
        }

        @Override
        public String toString() {
            return "WebSocketUserPrincipal{userId='" + userId + "', userType='" + userType + "'}";
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) return true;
            if (obj == null || getClass() != obj.getClass()) return false;
            WebSocketUserPrincipal that = (WebSocketUserPrincipal) obj;
            return userId.equals(that.userId);
        }

        @Override
        public int hashCode() {
            return userId.hashCode();
        }
    }
}