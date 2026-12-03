package com.dlqrevive.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * {@code dlq-revive.security.*}
 *
 * <pre>
 * dlq-revive:
 *   security:
 *     admin-password: ${DLQ_REVIVE_ADMIN_PASSWORD:}   # the built-in "admin" user
 *     users:
 *       - username: alice
 *         password: "{bcrypt}$2a$10$..."               # or plain text (hashed at startup)
 *         role: OPERATOR
 *       - username: auditor
 *         password: ${AUDITOR_PASSWORD}
 *         role: VIEWER
 * </pre>
 */
@ConfigurationProperties(prefix = "dlq-revive.security")
public class SecurityProperties {

    /** Password of the built-in "admin" user. Generated and logged at startup when empty. */
    private String adminPassword;

    private List<User> users = new ArrayList<>();

    public String getAdminPassword() {
        return adminPassword;
    }

    public void setAdminPassword(String adminPassword) {
        this.adminPassword = adminPassword;
    }

    public List<User> getUsers() {
        return users;
    }

    public void setUsers(List<User> users) {
        this.users = users;
    }

    public static class User {
        private String username;
        private String password;
        private Role role = Role.VIEWER;

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public Role getRole() {
            return role;
        }

        public void setRole(Role role) {
            this.role = role;
        }
    }
}
