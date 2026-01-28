package com.technonext.ridesharing.websocket.service;

import com.technonext.ridesharing.websocket.model.entity.UserSession;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class WebSocketSessionService {

    private final RedisTemplate<String, UserSession> userSessionRedisTemplate;
    private final StringRedisTemplate stringRedisTemplate;
    private final RedisTemplate<String, Set<String>> userSetRedisTemplate;

    // Redis keys
    private static final String SESSION_KEY_PREFIX = "ws:session:";
    private static final String USER_SESSIONS_KEY_PREFIX = "ws:user:sessions:";
    private static final String ACTIVE_USERS_KEY = "ws:active:users";
    private static final String USER_TYPE_KEY_PREFIX = "ws:usertype:";
    private static final String BIDDING_PARTICIPANTS_KEY_PREFIX = "ws:bidding:participants:";

    public void registerSession(String sessionId, Map<String, Object> sessionAttributes) {
        try {
            String userId = (String) sessionAttributes.get("userId");
            String userType = (String) sessionAttributes.get("userType");

            // *** IMPORTANT: Log the exact session attributes ***
            log.info("🔍 Registering session with attributes: {}", sessionAttributes);

            // Ensure userId is not null
            if (userId == null || userId.trim().isEmpty()) {
                log.error("❌ Cannot register session - userId is null or empty");
                return;
            }
            String deviceId = (String) sessionAttributes.get("deviceId");
            String ipAddress = (String) sessionAttributes.get("ipAddress");
            String userAgent = (String) sessionAttributes.get("userAgent");

            // Generate unique socket ID
            String socketId = generateSocketId();

            UserSession userSession = UserSession.builder()
                .sessionId(sessionId)
                .userId(userId)
                .userType(userType)
                .socketId(socketId)
                .deviceId(deviceId)
                .ipAddress(ipAddress)
                .userAgent(userAgent)
                .connectedAt(LocalDateTime.now())
                .lastActivityAt(LocalDateTime.now())
                .expiresAt(LocalDateTime.now().plusMinutes(10))
                .isActive(true)
                .subscribedChannels(new HashSet<>())
                .reconnectCount(0)
                .build();

            // Store session data
            String sessionKey = SESSION_KEY_PREFIX + sessionId;
            userSessionRedisTemplate.opsForValue().set(sessionKey, userSession, 10, TimeUnit.MINUTES);

            // Track user sessions
            String userSessionsKey = USER_SESSIONS_KEY_PREFIX + userId;
            stringRedisTemplate.opsForSet().add(userSessionsKey, sessionId);
            stringRedisTemplate.expire(userSessionsKey, 10, TimeUnit.MINUTES);

            // Add to active users
            stringRedisTemplate.opsForSet().add(ACTIVE_USERS_KEY, userId);
            stringRedisTemplate.expire(ACTIVE_USERS_KEY, 1, TimeUnit.HOURS);

            // Store user type mapping
            String userTypeKey = USER_TYPE_KEY_PREFIX + userId;
            stringRedisTemplate.opsForValue().set(userTypeKey, userType, 1, TimeUnit.HOURS);

            log.info("✅ Registered WebSocket session - sessionId: {}, userId: {}, socketId: {}, userType: {}",
                sessionId, userId, socketId, userType);

        } catch (Exception e) {
            log.error("❌ Failed to register WebSocket session: {}", sessionId, e);
        }
    }

    public void disconnectSession(String sessionId) {
        try {
            UserSession session = getSession(sessionId);
            if (session != null) {
                String userId = session.getUserId();

                // Mark session as inactive
                session.setActive(false);
                String sessionKey = SESSION_KEY_PREFIX + sessionId;
                userSessionRedisTemplate.opsForValue().set(sessionKey, session, 1, TimeUnit.MINUTES);

                // Remove from user sessions
                String userSessionsKey = USER_SESSIONS_KEY_PREFIX + userId;
                stringRedisTemplate.opsForSet().remove(userSessionsKey, sessionId);

                // Check if user has other active sessions
                Set<String> userSessions = stringRedisTemplate.opsForSet().members(userSessionsKey);
                if (userSessions == null || userSessions.isEmpty()) {
                    // Remove from active users
                    stringRedisTemplate.opsForSet().remove(ACTIVE_USERS_KEY, userId);
                    log.info("🔌 User {} completely disconnected (no active sessions)", userId);
                }

                log.info("🔌 Disconnected WebSocket session - sessionId: {}, userId: {}, socketId: {}",
                    sessionId, userId, session.getSocketId());
            }

        } catch (Exception e) {
            log.error("❌ Failed to disconnect WebSocket session: {}", sessionId, e);
        }
    }

    public void updateLastActivity(String sessionId) {
        try {
            UserSession session = getSession(sessionId);
            if (session != null) {
                session.updateLastActivity();
                String sessionKey = SESSION_KEY_PREFIX + sessionId;
                userSessionRedisTemplate.opsForValue().set(sessionKey, session, 10, TimeUnit.MINUTES);
            }
        } catch (Exception e) {
            log.error("❌ Failed to update last activity for session: {}", sessionId, e);
        }
    }

    public void addSubscription(String sessionId, String destination) {
        try {
            UserSession session = getSession(sessionId);
            if (session != null) {
                session.addSubscribedChannel(destination);
                String sessionKey = SESSION_KEY_PREFIX + sessionId;
                userSessionRedisTemplate.opsForValue().set(sessionKey, session, 10, TimeUnit.MINUTES);

                log.debug("📺 Added subscription - sessionId: {}, destination: {}", sessionId, destination);
            }
        } catch (Exception e) {
            log.error("❌ Failed to add subscription for session: {}", sessionId, e);
        }
    }

    public void removeSubscription(String sessionId, String destination) {
        try {
            UserSession session = getSession(sessionId);
            if (session != null) {
                session.removeSubscribedChannel(destination);
                String sessionKey = SESSION_KEY_PREFIX + sessionId;
                userSessionRedisTemplate.opsForValue().set(sessionKey, session, 10, TimeUnit.MINUTES);

                log.debug("📺 Removed subscription - sessionId: {}, destination: {}", sessionId, destination);
            }
        } catch (Exception e) {
            log.error("❌ Failed to remove subscription for session: {}", sessionId, e);
        }
    }

    public UserSession getSession(String sessionId) {
        try {
            String sessionKey = SESSION_KEY_PREFIX + sessionId;
            return userSessionRedisTemplate.opsForValue().get(sessionKey);
        } catch (Exception e) {
            log.error("❌ Failed to get session: {}", sessionId, e);
            return null;
        }
    }

    public List<UserSession> getUserSessions(String userId) {
        try {
            String userSessionsKey = USER_SESSIONS_KEY_PREFIX + userId;
            Set<String> sessionIds = stringRedisTemplate.opsForSet().members(userSessionsKey);

            if (sessionIds == null || sessionIds.isEmpty()) {
                return Collections.emptyList();
            }

            List<UserSession> sessions = new ArrayList<>();
            for (String sessionId : sessionIds) {
                UserSession session = getSession(sessionId);
                if (session != null && session.isActive()) {
                    sessions.add(session);
                }
            }

            return sessions;
        } catch (Exception e) {
            log.error("❌ Failed to get user sessions for userId: {}", userId, e);
            return Collections.emptyList();
        }
    }

    public boolean isUserOnline(String userId) {
        try {
             boolean isOnline = stringRedisTemplate.opsForSet().isMember(ACTIVE_USERS_KEY, userId);
             return isOnline;
        } catch (Exception e) {
            log.error("❌ Failed to check if user is online: {}", userId, e);
            return false;
        }
    }

    public String getUserType(String userId) {
        try {
            String userTypeKey = USER_TYPE_KEY_PREFIX + userId;
            return stringRedisTemplate.opsForValue().get(userTypeKey);
        } catch (Exception e) {
            log.error("❌ Failed to get user type for userId: {}", userId, e);
            return null;
        }
    }

    public Set<String> getActiveUsers() {
        try {
            return stringRedisTemplate.opsForSet().members(ACTIVE_USERS_KEY);
        } catch (Exception e) {
            log.error("❌ Failed to get active users", e);
            return Collections.emptySet();
        }
    }

    public void addToBiddingParticipants(String biddingId, String userId) {
        try {
            String key = BIDDING_PARTICIPANTS_KEY_PREFIX + biddingId;
            stringRedisTemplate.opsForSet().add(key, userId);
            stringRedisTemplate.expire(key, 1, TimeUnit.HOURS);

            log.debug("🎯 Added user {} to bidding participants: {}", userId, biddingId);
        } catch (Exception e) {
            log.error("❌ Failed to add user to bidding participants", e);
        }
    }

    public Set<String> getBiddingParticipants(String biddingId) {
        try {
            String key = BIDDING_PARTICIPANTS_KEY_PREFIX + biddingId;
            return stringRedisTemplate.opsForSet().members(key);
        } catch (Exception e) {
            log.error("❌ Failed to get bidding participants for: {}", biddingId, e);
            return Collections.emptySet();
        }
    }

    public void cleanupExpiredSessions() {
        try {
            Set<String> allSessionKeys = stringRedisTemplate.keys(SESSION_KEY_PREFIX + "*");
            if (allSessionKeys == null || allSessionKeys.isEmpty()) {
                return;
            }

            int cleanedCount = 0;
            for (String sessionKey : allSessionKeys) {
                UserSession session = userSessionRedisTemplate.opsForValue().get(sessionKey);
                if (session != null && session.isExpired()) {
                    disconnectSession(session.getSessionId());
                    cleanedCount++;
                }
            }

            if (cleanedCount > 0) {
                log.info("🧹 Cleaned up {} expired WebSocket sessions", cleanedCount);
            }

        } catch (Exception e) {
            log.error("❌ Failed to cleanup expired sessions", e);
        }
    }

    private String generateSocketId() {
        return "ws-" + System.currentTimeMillis() + "-" +
            UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    public Map<String, Object> getConnectionStats() {
        try {
            Set<String> activeUsers = getActiveUsers();
            Map<String, Object> stats = new HashMap<>();

            stats.put("totalActiveUsers", activeUsers != null ? activeUsers.size() : 0);
            stats.put("totalActiveSessions", getTotalActiveSessions());
            stats.put("riderCount", getUserCountByType("RIDER"));
            stats.put("driverCount", getUserCountByType("DRIVER"));
            stats.put("timestamp", LocalDateTime.now());

            return stats;
        } catch (Exception e) {
            log.error("❌ Failed to get connection stats", e);
            return Collections.emptyMap();
        }
    }

    private int getTotalActiveSessions() {
        Set<String> sessionKeys = stringRedisTemplate.keys(SESSION_KEY_PREFIX + "*");
        return sessionKeys != null ? sessionKeys.size() : 0;
    }

    private int getUserCountByType(String userType) {
        Set<String> userTypeKeys = stringRedisTemplate.keys(USER_TYPE_KEY_PREFIX + "*");
        if (userTypeKeys == null) return 0;

        int count = 0;
        for (String key : userTypeKeys) {
            String type = stringRedisTemplate.opsForValue().get(key);
            if (userType.equals(type)) {
                count++;
            }
        }
        return count;
    }
}