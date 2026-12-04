package com.dlqrevive.api;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.transform.JsonataEngine;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

/** Saved JSONata expressions: a shared team library. Anyone can use them; authors and admins can delete them. */
@RestController
@RequestMapping("/dlq/templates")
public class TemplateController {

    private final JdbcTemplate jdbcTemplate;
    private final AuditLogger auditLogger;
    private final JsonataEngine jsonataEngine;
    private final LimitsProperties limits;

    public TemplateController(JdbcTemplate jdbcTemplate, AuditLogger auditLogger, JsonataEngine jsonataEngine,
                              LimitsProperties limits) {
        this.jdbcTemplate = jdbcTemplate;
        this.auditLogger = auditLogger;
        this.jsonataEngine = jsonataEngine;
        this.limits = limits;
    }

    public record TemplateRequest(@NotBlank @Size(max = 255) String name, @NotBlank String expression) {}
    public record TemplateResponse(String id, String name, String expression, String createdBy) {}

    @PostMapping
    public TemplateResponse saveTemplate(@Valid @RequestBody TemplateRequest request, Authentication auth) {
        String user = auth.getName();
        if (!jsonataEngine.validate(request.expression())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "expression: not a valid JSONata expression");
        }
        if (limits.getMaxTemplates() > 0) {
            Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM transform_templates", Integer.class);
            if (count != null && count >= limits.getMaxTemplates()) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "There are already " + count
                        + " templates, the configured maximum (dlq-revive.limits.max-templates). Delete one first.");
            }
        }

        UUID id = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO transform_templates (id, name, expression, created_by, created_at) VALUES (?, ?, ?, ?, NOW())",
                id, request.name().trim(), request.expression(), user);
        auditLogger.logTemplate(AuditLogger.Action.TEMPLATE_SAVE, user, request.name());

        return new TemplateResponse(id.toString(), request.name().trim(), request.expression(), user);
    }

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

    /** The author or an ADMIN may delete a template. */
    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteTemplate(@PathVariable UUID id, Authentication auth) {
        List<String[]> rows = jdbcTemplate.query("SELECT name, created_by FROM transform_templates WHERE id = ?",
                (rs, i) -> new String[]{rs.getString("name"), rs.getString("created_by")}, id);
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Template " + id + " does not exist");
        }
        boolean admin = auth.getAuthorities().stream().anyMatch(a -> a.getAuthority().equals("ROLE_ADMIN"));
        if (!admin && !auth.getName().equals(rows.get(0)[1])) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN,
                    "Only " + rows.get(0)[1] + " (the author) or an admin can delete this template");
        }
        jdbcTemplate.update("DELETE FROM transform_templates WHERE id = ?", id);
        auditLogger.logTemplate(AuditLogger.Action.TEMPLATE_DELETE, auth.getName(), rows.get(0)[0]);
    }
}
