package com.dlqrevive.api;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.security.SecurityConfig;
import com.dlqrevive.transform.JsonataEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;

import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(TemplateController.class)
@Import({SecurityConfig.class, JsonataEngine.class, LimitsProperties.class, ApiExceptionHandler.class})
@WithMockUser(username = "alice", roles = {"VIEWER", "OPERATOR"})
class TemplateControllerTest {

    private static final String BODY = "{\"name\": \"My Template\", \"expression\": \"$uppercase(status)\"}";

    @Autowired private MockMvc mockMvc;
    @Autowired private LimitsProperties limits;
    @MockBean private JdbcTemplate jdbcTemplate;
    @MockBean private AuditLogger auditLogger;

    @AfterEach
    void reset() {
        limits.setMaxTemplates(0);
        Mockito.reset(jdbcTemplate, auditLogger);
    }

    @Test
    @DisplayName("GET /dlq/templates returns empty list when no templates exist")
    void getTemplates_empty() throws Exception {
        when(jdbcTemplate.query(anyString(), any(RowMapper.class))).thenReturn(Collections.emptyList());

        mockMvc.perform(get("/dlq/templates"))
                .andExpect(status().isOk())
                .andExpect(content().json("[]"));
    }

    @Test
    @DisplayName("POST /dlq/templates saves a template with the signed-in user as author")
    void saveTemplate_success() throws Exception {
        mockMvc.perform(post("/dlq/templates").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("My Template"))
                .andExpect(jsonPath("$.expression").value("$uppercase(status)"))
                .andExpect(jsonPath("$.createdBy").value("alice"));

        verify(jdbcTemplate).update(contains("INSERT INTO transform_templates"), any(), eq("My Template"),
                eq("$uppercase(status)"), eq("alice"));
        verify(auditLogger).logTemplate(AuditLogger.Action.TEMPLATE_SAVE, "alice", "My Template");
        // No limit configured: the count is never queried.
        verify(jdbcTemplate, never()).queryForObject(anyString(), eq(Integer.class));
    }

    @Test
    @DisplayName("POST /dlq/templates rejects a blank name and an invalid expression")
    void saveTemplate_validation() throws Exception {
        mockMvc.perform(post("/dlq/templates").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\": \" \", \"expression\": \"a\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("name")));
        mockMvc.perform(post("/dlq/templates").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\": \"x\", \"expression\": \"$uppercase(\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("JSONata")));
        verify(jdbcTemplate, never()).update(anyString(), any(Object[].class));
    }

    @Test
    @DisplayName("POST /dlq/templates returns 409 when the configured maximum is reached")
    void saveTemplate_limitReached() throws Exception {
        limits.setMaxTemplates(3);
        when(jdbcTemplate.queryForObject(anyString(), eq(Integer.class))).thenReturn(3);

        mockMvc.perform(post("/dlq/templates").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isConflict())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("max-templates")));
    }

    @Test
    @DisplayName("DELETE /dlq/templates/{id}: the author may delete")
    void delete_byAuthor() throws Exception {
        UUID id = UUID.randomUUID();
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), eq(id)))
                .thenReturn(Collections.singletonList(new String[]{"My Template", "alice"}));

        mockMvc.perform(delete("/dlq/templates/" + id)).andExpect(status().isNoContent());

        verify(jdbcTemplate).update("DELETE FROM transform_templates WHERE id = ?", id);
        verify(auditLogger).logTemplate(AuditLogger.Action.TEMPLATE_DELETE, "alice", "My Template");
    }

    @Test
    @WithMockUser(username = "bob", roles = {"VIEWER", "OPERATOR"})
    @DisplayName("DELETE /dlq/templates/{id}: another operator gets 403")
    void delete_byOtherUser() throws Exception {
        UUID id = UUID.randomUUID();
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), eq(id)))
                .thenReturn(Collections.singletonList(new String[]{"My Template", "alice"}));

        mockMvc.perform(delete("/dlq/templates/" + id)).andExpect(status().isForbidden());
        verify(jdbcTemplate, never()).update(anyString(), any(Object[].class));
    }

    @Test
    @WithMockUser(username = "root", roles = {"VIEWER", "OPERATOR", "ADMIN"})
    @DisplayName("DELETE /dlq/templates/{id}: an admin may delete anyone's template")
    void delete_byAdmin() throws Exception {
        UUID id = UUID.randomUUID();
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), eq(id)))
                .thenReturn(Collections.singletonList(new String[]{"My Template", "alice"}));

        mockMvc.perform(delete("/dlq/templates/" + id)).andExpect(status().isNoContent());
    }

    @Test
    @DisplayName("DELETE /dlq/templates/{id}: unknown id is 404")
    void delete_unknown() throws Exception {
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), any(UUID.class))).thenReturn(List.of());
        mockMvc.perform(delete("/dlq/templates/" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    @WithMockUser(username = "viewer", roles = {"VIEWER"})
    @DisplayName("DELETE /dlq/templates/{id}: a viewer is rejected by security")
    void delete_viewer() throws Exception {
        mockMvc.perform(delete("/dlq/templates/" + UUID.randomUUID())).andExpect(status().isForbidden());
        verifyNoInteractions(jdbcTemplate);
    }
}
