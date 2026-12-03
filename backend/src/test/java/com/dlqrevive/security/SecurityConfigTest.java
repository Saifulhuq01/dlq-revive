package com.dlqrevive.security;

import com.dlqrevive.api.DlqController;
import com.dlqrevive.api.MeController;
import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.reader.DLQReader;
import com.dlqrevive.redrive.RedriveEngine;
import com.dlqrevive.redrive.RedriveSummary;
import com.dlqrevive.transform.JsonataEngine;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Authentication and role rules, with users configured exactly as an operator would. */
@WebMvcTest({DlqController.class, MeController.class})
@Import({SecurityConfig.class, SecurityConfigTest.Clusters.class})
@TestPropertySource(properties = {
        "dlq-revive.security.admin-password=admin-password-123",
        "dlq-revive.security.users[0].username=vera",
        "dlq-revive.security.users[0].password=viewer-pass",
        "dlq-revive.security.users[0].role=VIEWER",
        "dlq-revive.security.users[1].username=otto",
        "dlq-revive.security.users[1].password={noop}operator-pass",
        "dlq-revive.security.users[1].role=OPERATOR",
})
class SecurityConfigTest {

    private static final String REDRIVE = """
            {"cluster":"local","targetTopic":"t","messages":[{"topic":"d","partition":0,"offset":0}]}""";

    @Autowired private MockMvc mockMvc;
    @Autowired private UserDetailsService users;
    @MockBean private DLQReader dlqReader;
    @MockBean private AuditLogger auditLogger;
    @MockBean private JsonataEngine jsonataEngine;
    @MockBean private RedriveEngine redriveEngine;

    @TestConfiguration
    static class Clusters {
        @Bean
        ClusterRegistry clusterRegistry() {
            return ClusterRegistry.of(new KafkaCluster("local", "localhost:9092", null));
        }
    }

    @Test
    @DisplayName("no credentials → 401 problem+json with a Basic challenge for curl/browsers")
    void anonymous_is401() throws Exception {
        mockMvc.perform(get("/dlq/clusters"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Basic realm=\"dlq-revive\""))
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(401));
    }

    @Test
    @DisplayName("the UI (X-Requested-With) gets no challenge, so the browser shows no native popup")
    void anonymousFromUi_hasNoChallenge() throws Exception {
        mockMvc.perform(get("/dlq/me").header("X-Requested-With", "XMLHttpRequest"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().doesNotExist("WWW-Authenticate"));
    }

    @Test
    @DisplayName("wrong password → 401")
    void wrongPassword_is401() throws Exception {
        mockMvc.perform(get("/dlq/me").with(httpBasic("vera", "nope")))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("/dlq/me returns the user and expanded roles")
    void me() throws Exception {
        mockMvc.perform(get("/dlq/me").with(httpBasic("otto", "operator-pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.username").value("otto"))
                .andExpect(jsonPath("$.roles").value(org.hamcrest.Matchers.contains("OPERATOR", "VIEWER")));
        mockMvc.perform(get("/dlq/me").with(httpBasic("admin", "admin-password-123")))
                .andExpect(jsonPath("$.roles").value(org.hamcrest.Matchers.contains("ADMIN", "OPERATOR", "VIEWER")));
    }

    @Test
    @DisplayName("a VIEWER can browse and preview but not redrive")
    void viewer_cannotRedrive() throws Exception {
        mockMvc.perform(get("/dlq/clusters").with(httpBasic("vera", "viewer-pass")))
                .andExpect(status().isOk());
        mockMvc.perform(post("/dlq/transform/preview").with(httpBasic("vera", "viewer-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content("{\"expression\":\"$\",\"sampleMessage\":\"{}\"}"))
                .andExpect(status().isOk());
        mockMvc.perform(post("/dlq/redrive").with(httpBasic("vera", "viewer-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content(REDRIVE))
                .andExpect(status().isForbidden())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
        verifyNoInteractions(redriveEngine);
    }

    @Test
    @DisplayName("an OPERATOR can redrive, and the audit/redrive user is the principal")
    void operator_canRedrive() throws Exception {
        when(redriveEngine.executeRedrive(any(), eq("otto"))).thenReturn(RedriveSummary.builder().produced(1).build());

        mockMvc.perform(post("/dlq/redrive").with(httpBasic("otto", "operator-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content(REDRIVE))
                .andExpect(status().isOk());
        verify(redriveEngine).executeRedrive(any(), eq("otto"));
    }

    @Test
    @DisplayName("plain-text passwords from config are stored hashed")
    void plainPasswords_areHashed() {
        assertThat(users.loadUserByUsername("vera").getPassword()).startsWith("{bcrypt}");
        assertThat(users.loadUserByUsername("admin").getPassword()).startsWith("{bcrypt}");
        assertThat(users.loadUserByUsername("otto").getPassword()).isEqualTo("{noop}operator-pass");
    }

    @Test
    @DisplayName("without any configuration there is still an admin, with a generated password")
    void generatedAdminPassword() {
        UserDetailsService generated = new SecurityConfig().userDetailsService(new SecurityProperties(),
                new SecurityConfig().passwordEncoder());

        assertThat(generated.loadUserByUsername("admin").getAuthorities()).hasSize(3);
        assertThat(List.of(generated.loadUserByUsername("admin").getPassword())).allMatch(p -> p.startsWith("{bcrypt}"));
    }
}
