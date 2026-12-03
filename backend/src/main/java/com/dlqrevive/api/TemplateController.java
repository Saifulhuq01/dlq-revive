package com.dlqrevive.api;

import com.dlqrevive.audit.AuditLogger;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/dlq/templates")
public class TemplateController {

    private final JdbcTemplate jdbcTemplate;
    private final AuditLogger auditLogger;

    public TemplateController(JdbcTemplate jdbcTemplate, AuditLogger auditLogger) {
        this.jdbcTemplate = jdbcTemplate;
        this.auditLogger = auditLogger;
    }

    public record TemplateRequest(String name, String expression) {}
    public record TemplateResponse(String id, String name, String expression, String createdBy) {}

    @PostMapping
    public TemplateResponse saveTemplate(@RequestBody TemplateRequest request, Authentication auth) {
        String user = auth.getName();

        // Check if user already has 1 template
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM transform_templates WHERE created_by = ?",
                Integer.class, user);

        if (count != null && count >= 1) {
            throw new ResponseStatusException(HttpStatus.PAYMENT_REQUIRED,
                    "Free tier limit reached. Please upgrade to save more than 1 template.");
        }

        UUID id = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO transform_templates (id, name, expression, created_by, created_at) VALUES (?, ?, ?, ?, NOW())",
                id, request.name(), request.expression(), user);
        auditLogger.logTemplate(AuditLogger.Action.TEMPLATE_SAVE, user, request.name());

        return new TemplateResponse(id.toString(), request.name(), request.expression(), user);
    }

    /** Templates are a shared team library: everyone sees every template, with its author. */
    @GetMapping
    public List<TemplateResponse> getTemplates() {
        return jdbcTemplate.query(
                "SELECT id, name, expression, created_by FROM transform_templates ORDER BY created_at DESC",
                (rs, rowNum) -> new TemplateResponse(
                        rs.getString("id"),
                        rs.getString("name"),
                        rs.getString("expression"),
                        rs.getString("created_by")
                ));
    }
}
