package com.technonext.ridesharing.websocket.config;

import com.technonext.ridesharing.websocket.interceptor.WebSocketChannelInterceptor;
import com.technonext.ridesharing.websocket.interceptor.WebSocketHandshakeInterceptor;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.ChannelRegistration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

@Configuration
@EnableWebSocketMessageBroker
@RequiredArgsConstructor
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    private final WebSocketHandshakeInterceptor handshakeInterceptor;
    private final WebSocketChannelInterceptor channelInterceptor;

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/topic", "/queue", "/user");
        registry.setApplicationDestinationPrefixes("/app");

        // This is crucial - ensure this matches what you're using
        registry.setUserDestinationPrefix("/user");
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        // Register WebSocket endpoint with SockJS fallback
        registry.addEndpoint("/ws")
            .addInterceptors(handshakeInterceptor)
            .setAllowedOriginPatterns("*") // Configure properly for production
            .withSockJS()
            .setSessionCookieNeeded(false);

        // Native WebSocket endpoint (without SockJS)
        registry.addEndpoint("/ws-native")
            .addInterceptors(handshakeInterceptor)
            .setAllowedOriginPatterns("*");
    }

    @Override
    public void configureClientInboundChannel(ChannelRegistration registration) {
        // Add interceptor for incoming messages
        registration.interceptors(channelInterceptor);

        // Configure thread pool for handling incoming messages
        registration.taskExecutor()
            .corePoolSize(10)
            .maxPoolSize(50)
            .keepAliveSeconds(60);
    }

    @Override
    public void configureClientOutboundChannel(ChannelRegistration registration) {
        // Configure thread pool for outgoing messages
        registration.taskExecutor()
            .corePoolSize(10)
            .maxPoolSize(50)
            .keepAliveSeconds(60);
    }
}