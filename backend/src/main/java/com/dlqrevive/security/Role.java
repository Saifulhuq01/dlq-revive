package com.dlqrevive.security;

import java.util.List;

/** What a user may do. Each role includes everything the roles below it can do. */
public enum Role {
    /** Browse clusters, topics and messages, preview transforms, read templates and the audit trail. */
    VIEWER,
    /** Everything a viewer can, plus redrive messages and manage templates. */
    OPERATOR,
    /** Everything. Reserved for administration features. */
    ADMIN;

    /** Spring authorities for this role and every role it includes. */
    List<String> authorities() {
        return switch (this) {
            case VIEWER -> List.of("ROLE_VIEWER");
            case OPERATOR -> List.of("ROLE_VIEWER", "ROLE_OPERATOR");
            case ADMIN -> List.of("ROLE_VIEWER", "ROLE_OPERATOR", "ROLE_ADMIN");
        };
    }
}
