import { TestBed } from '@angular/core/testing';
import { provideRouter, Router } from '@angular/router';
import { HttpErrorResponse } from '@angular/common/http';
import { of, throwError } from 'rxjs';
import { vi } from 'vitest';

import { ConnectComponent } from './connect.component';
import { DlqApiService } from '../services/dlq-api.service';
import { ConnectionService } from '../services/connection.service';

describe('ConnectComponent', () => {
  let api: { getClusters: ReturnType<typeof vi.fn>; getTopics: ReturnType<typeof vi.fn> };

  function create() {
    const fixture = TestBed.createComponent(ConnectComponent);
    fixture.detectChanges();
    return fixture;
  }

  beforeEach(() => {
    sessionStorage.clear();
    api = { getClusters: vi.fn(), getTopics: vi.fn() };
    TestBed.configureTestingModule({
      imports: [ConnectComponent],
      providers: [provideRouter([]), { provide: DlqApiService, useValue: api }],
    });
  });

  it('auto-selects the only cluster and tests it by listing topics, DLQ-like names first', () => {
    api.getClusters.mockReturnValue(of([{ name: 'local', bootstrapServers: 'kafka:29092' }]));
    api.getTopics.mockReturnValue(of(['orders', 'payments.dlq', 'audit']));

    const c = create().componentInstance;

    expect(api.getTopics).toHaveBeenCalledWith('local');
    expect(c.cluster()).toBe('local');
    expect(c.topicOptions()[0]).toBe('payments.dlq');
    expect(c.canConnect()).toBe(false);
  });

  it('stores the cluster + topic and navigates to Browse', () => {
    api.getClusters.mockReturnValue(of([{ name: 'local', bootstrapServers: 'kafka:29092' }]));
    api.getTopics.mockReturnValue(of(['payments.dlq']));
    const router = TestBed.inject(Router);
    const navigate = vi.spyOn(router, 'navigate').mockResolvedValue(true);

    const c = create().componentInstance;
    c.topic.set('payments.dlq');
    c.connect();

    expect(TestBed.inject(ConnectionService).getConnection()).toEqual({ cluster: 'local', topicName: 'payments.dlq' });
    expect(navigate).toHaveBeenCalledWith(['/browse']);
  });

  it('shows the backend reason when the cluster is unreachable', () => {
    api.getClusters.mockReturnValue(of([{ name: 'local', bootstrapServers: 'kafka:29092' }]));
    api.getTopics.mockReturnValue(throwError(() => new HttpErrorResponse({
      status: 504, error: { status: 504, detail: 'Timed out reaching cluster local (kafka:29092).' },
    })));

    const fixture = create();

    expect(fixture.componentInstance.error()).toContain('Timed out reaching cluster local');
    expect(fixture.nativeElement.textContent).toContain('Retry');
  });

  it('does not pick a cluster when several are configured', () => {
    api.getClusters.mockReturnValue(of([
      { name: 'local', bootstrapServers: 'kafka:29092' },
      { name: 'prod', bootstrapServers: 'b:9093' },
    ]));

    const c = create().componentInstance;

    expect(c.cluster()).toBeNull();
    expect(api.getTopics).not.toHaveBeenCalled();
  });
});
