package com.dlqrevive.api;

import com.dlqrevive.redrive.RedriveJobRequest;
import com.dlqrevive.redrive.RedriveJobService;
import com.dlqrevive.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(JobController.class)
@Import(SecurityConfig.class)
class JobControllerTest {

    private static final String BODY = """
            {"cluster":"local","sourceTopic":"payments.dlq","partitions":[0],"fromOffset":10,"toOffset":20,
             "targetTopic":"payments.retry","filter":"status = 'x'","dryRun":true,"user":"mallory"}""";

    @Autowired private MockMvc mockMvc;
    @MockBean private RedriveJobService jobs;

    @AfterEach
    void reset() {
        Mockito.reset(jobs);
    }

    @Test
    @WithMockUser(username = "alice", roles = {"VIEWER", "OPERATOR"})
    @DisplayName("POST /dlq/jobs queues a job as the signed-in user and returns 202")
    void create() throws Exception {
        when(jobs.submit(any(), eq("alice"))).thenReturn(null);

        mockMvc.perform(post("/dlq/jobs").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isAccepted());

        verify(jobs).submit(new RedriveJobRequest("local", "payments.dlq", List.of(0), 10L, 20L, "payments.retry",
                null, "status = 'x'", true), "alice");
    }

    @Test
    @WithMockUser(username = "alice", roles = {"VIEWER", "OPERATOR"})
    @DisplayName("POST /dlq/jobs validates required fields and negative offsets")
    void validation() throws Exception {
        mockMvc.perform(post("/dlq/jobs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"cluster\":\"local\",\"sourceTopic\":\"a\",\"fromOffset\":-1}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("targetTopic")));
        verifyNoInteractions(jobs);
    }

    @Test
    @WithMockUser(username = "viewer", roles = {"VIEWER"})
    @DisplayName("a viewer can list jobs but not create, cancel or retry them")
    void viewer() throws Exception {
        when(jobs.list()).thenReturn(List.of());
        UUID id = UUID.randomUUID();
        mockMvc.perform(get("/dlq/jobs")).andExpect(status().isOk());
        mockMvc.perform(post("/dlq/jobs").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/dlq/jobs/" + id + "/cancel")).andExpect(status().isForbidden());
        mockMvc.perform(post("/dlq/jobs/" + id + "/retry")).andExpect(status().isForbidden());
        verify(jobs).list();
        verifyNoMoreInteractions(jobs);
    }

    @Test
    @WithMockUser(username = "alice", roles = {"VIEWER", "OPERATOR"})
    @DisplayName("unknown job id is a 404 problem")
    void unknown() throws Exception {
        UUID id = UUID.randomUUID();
        when(jobs.get(id)).thenThrow(new ResponseStatusException(HttpStatus.NOT_FOUND, "Redrive job " + id + " does not exist"));
        mockMvc.perform(get("/dlq/jobs/" + id))
                .andExpect(status().isNotFound())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
    }
}
