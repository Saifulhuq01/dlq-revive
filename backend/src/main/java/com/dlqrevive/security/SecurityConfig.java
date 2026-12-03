package com.dlqrevive.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

import java.io.IOException;
import java.net.URI;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Every /dlq endpoint requires a user. Stateless HTTP Basic: no session, no cookie, so no CSRF.
 *
 * <ul>
 *   <li>VIEWER: all GETs, transform preview</li>
 *   <li>OPERATOR: + redrive (incl. jobs), template changes</li>
 *   <li>ADMIN: + everything else</li>
 * </ul>
 */
@Configuration
@EnableConfigurationProperties(SecurityProperties.class)
public class SecurityConfig {

    private static final Logger log = LoggerFactory.getLogger(SecurityConfig.class);
    static final String ADMIN_USER = "admin";
    private static final int MIN_RECOMMENDED_PASSWORD_LENGTH = 12;

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, ObjectMapper objectMapper) throws Exception {
        http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .httpBasic(basic -> basic.authenticationEntryPoint((req, res, e) ->
                        problem(objectMapper, req, res, HttpStatus.UNAUTHORIZED, "Sign in to use DLQ Revive.")))
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint((req, res, e) ->
                                problem(objectMapper, req, res, HttpStatus.UNAUTHORIZED, "Sign in to use DLQ Revive."))
                        .accessDeniedHandler((req, res, e) ->
                                problem(objectMapper, req, res, HttpStatus.FORBIDDEN,
                                        "Your role does not allow this. Redrive, jobs and template changes need OPERATOR.")))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(HttpMethod.POST, "/dlq/redrive", "/dlq/redrive/**").hasRole("OPERATOR")
                        .requestMatchers(HttpMethod.POST, "/dlq/jobs", "/dlq/jobs/**").hasRole("OPERATOR")
                        .requestMatchers(HttpMethod.POST, "/dlq/templates/**", "/dlq/templates").hasRole("OPERATOR")
                        .requestMatchers(HttpMethod.PUT, "/dlq/templates/**").hasRole("OPERATOR")
                        .requestMatchers(HttpMethod.DELETE, "/dlq/templates/**").hasRole("OPERATOR")
                        .requestMatchers(HttpMethod.POST, "/dlq/transform/preview").hasRole("VIEWER")
                        .requestMatchers(HttpMethod.GET, "/dlq/**").hasRole("VIEWER")
                        .requestMatchers("/error").permitAll()
                        .anyRequest().hasRole("ADMIN"));
        return http.build();
    }

    @Bean
    PasswordEncoder passwordEncoder() {
        return PasswordEncoderFactories.createDelegatingPasswordEncoder();
    }

    @Bean
    UserDetailsService userDetailsService(SecurityProperties properties, PasswordEncoder encoder) {
        List<UserDetails> users = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (SecurityProperties.User u : properties.getUsers()) {
            if (u.getUsername() == null || u.getUsername().isBlank() || u.getPassword() == null || u.getPassword().isBlank()) {
                throw new IllegalStateException("Every dlq-revive.security.users entry needs a username and password");
            }
            if (!names.add(u.getUsername())) {
                throw new IllegalStateException("Duplicate user '" + u.getUsername() + "' in dlq-revive.security.users");
            }
            users.add(user(u.getUsername(), u.getPassword(), u.getRole(), encoder));
        }

        if (!names.contains(ADMIN_USER)) {
            String password = properties.getAdminPassword();
            if (password == null || password.isBlank()) {
                password = generatePassword();
                log.warn("\n\n  No admin password configured. Generated one for this run:\n\n"
                        + "      user: {}   password: {}\n\n"
                        + "  Set DLQ_REVIVE_ADMIN_PASSWORD to choose your own.\n", ADMIN_USER, password);
            } else if (password.length() < MIN_RECOMMENDED_PASSWORD_LENGTH) {
                log.warn("The '{}' password is shorter than {} characters. Fine on a laptop; change "
                        + "DLQ_REVIVE_ADMIN_PASSWORD before anyone else can reach this instance.",
                        ADMIN_USER, MIN_RECOMMENDED_PASSWORD_LENGTH);
            }
            users.add(user(ADMIN_USER, password, Role.ADMIN, encoder));
        }
        log.info("DLQ Revive users: {}", users.stream()
                .map(u -> u.getUsername() + " " + u.getAuthorities()).toList());
        return new InMemoryUserDetailsManager(users);
    }

    /** Plain-text passwords are hashed now; values with an {id} prefix ({bcrypt}, {noop}, ...) are used as-is. */
    private static UserDetails user(String username, String password, Role role, PasswordEncoder encoder) {
        String stored = password.startsWith("{") ? password : encoder.encode(password);
        return User.withUsername(username)
                .password(stored)
                .authorities(role.authorities().toArray(String[]::new))
                .build();
    }

    private static String generatePassword() {
        byte[] bytes = new byte[18];
        new SecureRandom().nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * 401/403 as problem+json. Browsers only get a WWW-Authenticate challenge (native login popup)
     * when the request is not from the DLQ Revive UI, which sends X-Requested-With.
     */
    private static void problem(ObjectMapper mapper, HttpServletRequest req, HttpServletResponse res,
                                HttpStatus status, String detail) throws IOException {
        if (status == HttpStatus.UNAUTHORIZED && !"XMLHttpRequest".equals(req.getHeader("X-Requested-With"))) {
            res.setHeader("WWW-Authenticate", "Basic realm=\"dlq-revive\"");
        }
        ProblemDetail body = ProblemDetail.forStatusAndDetail(status, detail);
        body.setInstance(URI.create(req.getRequestURI()));
        res.setStatus(status.value());
        res.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        mapper.writeValue(res.getOutputStream(), body);
    }
}
