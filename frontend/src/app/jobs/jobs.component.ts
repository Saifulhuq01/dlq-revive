import { Component, computed, DestroyRef, inject, OnInit, signal } from '@angular/core';
import { DatePipe, DecimalPipe } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { ActivatedRoute } from '@angular/router';
import { interval } from 'rxjs';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { MatCardModule } from '@angular/material/card';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSlideToggleModule } from '@angular/material/slide-toggle';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { MatSelectModule } from '@angular/material/select';
import { MatSnackBar, MatSnackBarModule } from '@angular/material/snack-bar';
import {
  DlqApiService, RedriveJob, RedriveJobRequest, TransformTemplate, apiErrorMessage, isJobActive,
} from '../services/dlq-api.service';
import { ConnectionService } from '../services/connection.service';
import { AuthService } from '../auth/auth.service';

/**
 * Background redrive jobs: a whole topic, some partitions or an offset range, optionally
 * filtered (JSONata predicate) and transformed. Start with a dry run, check the samples,
 * then run it for real.
 */
@Component({
  selector: 'app-jobs',
  standalone: true,
  imports: [
    DatePipe,
    DecimalPipe,
    FormsModule,
    MatCardModule,
    MatButtonModule,
    MatIconModule,
    MatFormFieldModule,
    MatInputModule,
    MatSlideToggleModule,
    MatProgressBarModule,
    MatProgressSpinnerModule,
    MatSelectModule,
    MatSnackBarModule,
  ],
  templateUrl: './jobs.component.html',
  styleUrl: './jobs.component.scss',
})
export class JobsComponent implements OnInit {
  private api = inject(DlqApiService);
  private connection = inject(ConnectionService);
  private route = inject(ActivatedRoute);
  private snackBar = inject(MatSnackBar);
  private destroyRef = inject(DestroyRef);
  readonly auth = inject(AuthService);

  static readonly POLL_MS = 1500;

  // form
  readonly sourceTopic = signal('');
  readonly partitions = signal('');
  readonly fromOffset = signal<number | null>(null);
  readonly toOffset = signal<number | null>(null);
  readonly targetTopic = signal('');
  readonly filter = signal('');
  readonly expression = signal('');
  readonly dryRun = signal(true);
  readonly submitting = signal(false);
  readonly formError = signal<string | null>(null);
  readonly templates = signal<TransformTemplate[]>([]);

  // list
  readonly jobs = signal<RedriveJob[]>([]);
  readonly loading = signal(true);
  readonly listError = signal<string | null>(null);
  readonly expandedId = signal<string | null>(null);
  readonly anyActive = computed(() => this.jobs().some(isJobActive));

  readonly cluster = computed(() => this.connection.getConnection()?.cluster ?? 'local');
  readonly partitionList = computed(() => parsePartitions(this.partitions()));
  readonly canSubmit = computed(() =>
    this.auth.canRedrive() && !this.submitting() && !!this.sourceTopic().trim() && !!this.targetTopic().trim()
    && this.partitionList() !== undefined);

  ngOnInit() {
    const params = this.route.snapshot.queryParamMap;
    this.sourceTopic.set(params.get('topic') ?? this.connection.getConnection()?.topicName ?? '');
    if (params.get('partition') !== null) {
      this.partitions.set(params.get('partition')!);
    }
    this.load();
    this.api.getTemplates().subscribe({ next: t => this.templates.set(t), error: () => {} });
    interval(JobsComponent.POLL_MS)
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe(() => {
        if (this.anyActive()) this.load();
      });
  }

  load() {
    this.api.getJobs().subscribe({
      next: jobs => {
        this.jobs.set(jobs);
        this.loading.set(false);
        this.listError.set(null);
      },
      error: err => {
        this.loading.set(false);
        this.listError.set(apiErrorMessage(err));
      },
    });
  }

  useTemplate(id: string) {
    const t = this.templates().find(x => x.id === id);
    if (t) this.expression.set(t.expression);
  }

  submit() {
    const partitions = this.partitionList();
    if (!this.canSubmit() || partitions === undefined) return;
    const request: RedriveJobRequest = {
      cluster: this.cluster(),
      sourceTopic: this.sourceTopic().trim(),
      partitions: partitions.length ? partitions : null,
      fromOffset: this.fromOffset(),
      toOffset: this.toOffset(),
      targetTopic: this.targetTopic().trim(),
      expression: blankToNull(this.expression()),
      filter: blankToNull(this.filter()),
      dryRun: this.dryRun(),
    };
    this.start(request);
  }

  /** Runs a finished dry run for real, with exactly the same settings. */
  runForReal(job: RedriveJob) {
    this.start({ ...requestOf(job), dryRun: false });
  }

  retry(job: RedriveJob) {
    this.api.retryJob(job.id).subscribe({
      next: created => this.added(created),
      error: err => this.snackBar.open(apiErrorMessage(err), 'Close', { duration: 6000 }),
    });
  }

  cancel(job: RedriveJob) {
    this.api.cancelJob(job.id).subscribe({
      next: updated => this.replace(updated),
      error: err => this.snackBar.open(apiErrorMessage(err), 'Close', { duration: 6000 }),
    });
  }

  /** Copies a job's settings into the form, to adjust and run again. */
  edit(job: RedriveJob) {
    this.sourceTopic.set(job.sourceTopic);
    this.partitions.set(job.partitions?.join(', ') ?? '');
    this.fromOffset.set(job.fromOffset);
    this.toOffset.set(job.toOffset);
    this.targetTopic.set(job.targetTopic);
    this.filter.set(job.filter ?? '');
    this.expression.set(job.expression ?? '');
    this.dryRun.set(true);
    window.scrollTo?.({ top: 0, behavior: 'smooth' });
  }

  toggle(job: RedriveJob) {
    this.expandedId.update(id => (id === job.id ? null : job.id));
  }

  percent(job: RedriveJob): number {
    if (!isJobActive(job) && job.status === 'COMPLETED') return 100;
    return job.total ? Math.min(100, Math.round((100 * job.scanned) / job.total)) : 0;
  }

  isActive(job: RedriveJob) {
    return isJobActive(job);
  }

  private start(request: RedriveJobRequest) {
    this.submitting.set(true);
    this.formError.set(null);
    this.api.createJob(request).subscribe({
      next: job => {
        this.submitting.set(false);
        this.added(job);
      },
      error: err => {
        this.submitting.set(false);
        this.formError.set(apiErrorMessage(err));
      },
    });
  }

  private added(job: RedriveJob) {
    this.jobs.update(list => [job, ...list.filter(j => j.id !== job.id)]);
    this.expandedId.set(job.id);
    this.snackBar.open(job.dryRun ? 'Dry run started' : 'Redrive job started', 'Close', { duration: 3000 });
  }

  private replace(job: RedriveJob) {
    this.jobs.update(list => list.map(j => (j.id === job.id ? job : j)));
  }
}

/** "0, 2,3" → [0, 2, 3]; "" → []; anything else → undefined (invalid). */
export function parsePartitions(text: string): number[] | undefined {
  const parts = text.split(',').map(p => p.trim()).filter(p => p.length > 0);
  if (parts.some(p => !/^\d+$/.test(p))) return undefined;
  return [...new Set(parts.map(Number))].sort((a, b) => a - b);
}

function blankToNull(s: string): string | null {
  return s.trim() ? s.trim() : null;
}

function requestOf(job: RedriveJob): RedriveJobRequest {
  return {
    cluster: job.cluster, sourceTopic: job.sourceTopic, partitions: job.partitions, fromOffset: job.fromOffset,
    toOffset: job.toOffset, targetTopic: job.targetTopic, expression: job.expression, filter: job.filter,
    dryRun: job.dryRun,
  };
}
