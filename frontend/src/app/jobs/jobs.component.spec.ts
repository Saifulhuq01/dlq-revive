import { TestBed } from '@angular/core/testing';
import { ActivatedRoute, convertToParamMap } from '@angular/router';
import { NoopAnimationsModule } from '@angular/platform-browser/animations';
import { of, throwError } from 'rxjs';
import { HttpErrorResponse } from '@angular/common/http';
import { JobsComponent, parsePartitions } from './jobs.component';
import { DlqApiService, RedriveJob } from '../services/dlq-api.service';
import { ConnectionService } from '../services/connection.service';
import { AuthService } from '../auth/auth.service';

function job(overrides: Partial<RedriveJob> = {}): RedriveJob {
  return {
    id: 'j1', status: 'COMPLETED', dryRun: true, createdBy: 'alice', createdAt: '', updatedAt: '', finishedAt: null,
    cluster: 'local', sourceTopic: 'payments.dlq', partitions: [1], fromOffset: 5, toOffset: 9,
    targetTopic: 'payments.retry', expression: '$', filter: "status = 'bad'",
    total: 5, scanned: 5, produced: 2, skipped: 0, failed: 0, filtered: 3, error: null, errors: [], samples: [],
    ...overrides,
  };
}

describe('JobsComponent', () => {
  let api: Record<string, ReturnType<typeof vi.fn>>;
  const route = { snapshot: { queryParamMap: convertToParamMap({}) } };

  function create(query: Record<string, string> = {}) {
    route.snapshot.queryParamMap = convertToParamMap(query);
    const fixture = TestBed.createComponent(JobsComponent);
    fixture.detectChanges();
    return fixture.componentInstance;
  }

  beforeEach(() => {
    api = {
      getJobs: vi.fn().mockReturnValue(of([])),
      getTemplates: vi.fn().mockReturnValue(of([])),
      createJob: vi.fn(),
      cancelJob: vi.fn(),
      retryJob: vi.fn(),
    };
    TestBed.configureTestingModule({
      imports: [JobsComponent, NoopAnimationsModule],
      providers: [{ provide: DlqApiService, useValue: api }, { provide: ActivatedRoute, useValue: route }],
    });
    TestBed.inject(ConnectionService).connect({ cluster: 'prod', topicName: 'orders.dlq' });
    TestBed.inject(AuthService).user.set({ username: 'alice', roles: ['VIEWER', 'OPERATOR'] });
  });

  it('parses partition lists', () => {
    expect(parsePartitions('')).toEqual([]);
    expect(parsePartitions(' 2, 0,2 ')).toEqual([0, 2]);
    expect(parsePartitions('1,x')).toBeUndefined();
    expect(parsePartitions('-1')).toBeUndefined();
  });

  it('prefills the source topic and partition from the query, else from the connection', () => {
    const c = create({ topic: 'payments.dlq', partition: '3' });
    expect(c.sourceTopic()).toBe('payments.dlq');
    expect(c.partitions()).toBe('3');
  });

  it('defaults the source topic to the connected topic and submits a dry run on the connected cluster', () => {
    const c = create();
    expect(c.sourceTopic()).toBe('orders.dlq');
    api['createJob'].mockReturnValue(of(job({ id: 'new', status: 'QUEUED' })));

    c.partitions.set('1, 0');
    c.targetTopic.set('orders.retry');
    c.filter.set("  status = 'bad' ");
    c.submit();

    expect(api['createJob']).toHaveBeenCalledWith({
      cluster: 'prod', sourceTopic: 'orders.dlq', partitions: [0, 1], fromOffset: null, toOffset: null,
      targetTopic: 'orders.retry', expression: null, filter: "status = 'bad'", dryRun: true,
    });
    expect(c.jobs()[0].id).toBe('new');
    expect(c.expandedId()).toBe('new');
  });

  it('cannot submit with an invalid partition list or as a viewer', () => {
    const c = create();
    c.targetTopic.set('t');
    c.partitions.set('a');
    expect(c.canSubmit()).toBe(false);
    c.partitions.set('');
    expect(c.canSubmit()).toBe(true);
    TestBed.inject(AuthService).user.set({ username: 'v', roles: ['VIEWER'] });
    expect(c.canSubmit()).toBe(false);
  });

  it('"Run for real" resubmits a dry run with the same settings and dryRun=false', () => {
    const c = create();
    api['createJob'].mockReturnValue(of(job({ id: 'real', dryRun: false, status: 'QUEUED' })));

    c.runForReal(job());

    expect(api['createJob']).toHaveBeenCalledWith(expect.objectContaining({
      sourceTopic: 'payments.dlq', partitions: [1], fromOffset: 5, toOffset: 9, filter: "status = 'bad'", dryRun: false,
    }));
  });

  it('shows the server problem detail when a job is rejected', () => {
    const c = create();
    api['createJob'].mockReturnValue(throwError(() => new HttpErrorResponse({
      status: 404, error: { detail: "Unknown cluster 'prod'" },
    })));
    c.targetTopic.set('t');
    c.submit();
    expect(c.formError()).toBe("Unknown cluster 'prod'");
    expect(c.submitting()).toBe(false);
  });

  it('progress is scanned/total, and 100% once completed', () => {
    const c = create();
    expect(c.percent(job({ status: 'RUNNING', scanned: 1, total: 4 }))).toBe(25);
    expect(c.percent(job({ status: 'COMPLETED', scanned: 0, total: 0 }))).toBe(100);
    expect(c.percent(job({ status: 'QUEUED', total: 0, scanned: 0 }))).toBe(0);
  });
});
