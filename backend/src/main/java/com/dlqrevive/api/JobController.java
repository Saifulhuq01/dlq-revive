package com.dlqrevive.api;

import com.dlqrevive.redrive.RedriveJob;
import com.dlqrevive.redrive.RedriveJobRequest;
import com.dlqrevive.redrive.RedriveJobService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

/** Background redrive jobs. Create returns 202; poll GET /dlq/jobs/{id} for progress. */
@RestController
@RequestMapping("/dlq/jobs")
public class JobController {

    private final RedriveJobService jobs;

    public JobController(RedriveJobService jobs) {
        this.jobs = jobs;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public RedriveJob create(@Valid @RequestBody RedriveJobRequest request, Authentication auth) {
        return jobs.submit(request, auth.getName());
    }

    @GetMapping
    public List<RedriveJob> list() {
        return jobs.list();
    }

    @GetMapping("/{id}")
    public RedriveJob get(@PathVariable UUID id) {
        return jobs.get(id);
    }

    @PostMapping("/{id}/cancel")
    public RedriveJob cancel(@PathVariable UUID id) {
        return jobs.cancel(id);
    }

    /** Runs the job again as a new job; messages already redriven are skipped. */
    @PostMapping("/{id}/retry")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public RedriveJob retry(@PathVariable UUID id, Authentication auth) {
        return jobs.retry(id, auth.getName());
    }
}
