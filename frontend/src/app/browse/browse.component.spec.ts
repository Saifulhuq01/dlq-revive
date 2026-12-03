import { TestBed } from '@angular/core/testing';
import { Router } from '@angular/router';
import { NoopAnimationsModule } from '@angular/platform-browser/animations';
import { of, throwError } from 'rxjs';
import { HttpErrorResponse } from '@angular/common/http';
import { BrowseComponent } from './browse.component';
import { DlqApiService, DlqMessage, MessagePage, PartitionSummary } from '../services/dlq-api.service';
import { ConnectionService } from '../services/connection.service';

function msg(partition: number, offset: number): DlqMessage {
  return { topic: 'payments.dlq', partition, offset, key: `k${offset}`, value: '{}', timestamp: 0, headers: {} };
}

function page(partition: number, offsets: number[], nextOffset: number, hasMore: boolean): MessagePage {
  return {
    topic: 'payments.dlq', partition, fromOffset: offsets[0] ?? nextOffset, nextOffset,
    beginningOffset: 0, endOffset: 100, hasMore, messages: offsets.map(o => msg(partition, o)),
  };
}

describe('BrowseComponent', () => {
  const partitions: PartitionSummary[] = [
    { partition: 0, beginningOffset: 0, endOffset: 0, messageCount: 0 },
    { partition: 1, beginningOffset: 10, endOffset: 13, messageCount: 3 },
    { partition: 2, beginningOffset: 0, endOffset: 1, messageCount: 1 },
  ];
  let api: { getPartitions: ReturnType<typeof vi.fn>; getMessages: ReturnType<typeof vi.fn> };
  let router: { navigate: ReturnType<typeof vi.fn> };
  let connection: ConnectionService;

  function create() {
    const fixture = TestBed.createComponent(BrowseComponent);
    fixture.detectChanges(); // runs ngOnInit
    return fixture.componentInstance;
  }

  beforeEach(() => {
    api = { getPartitions: vi.fn(), getMessages: vi.fn() };
    router = { navigate: vi.fn() };
    TestBed.configureTestingModule({
      imports: [BrowseComponent, NoopAnimationsModule],
      providers: [
        { provide: DlqApiService, useValue: api },
        { provide: Router, useValue: router },
      ],
    });
    connection = TestBed.inject(ConnectionService);
    connection.connect({ cluster: 'local', topicName: 'payments.dlq' });
  });

  it('starts on the first partition that has messages, at its beginning offset', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages.mockReturnValue(of(page(1, [10, 11], 12, true)));

    const c = create();

    expect(c.selectedPartition()).toBe(1);
    expect(api.getMessages).toHaveBeenCalledWith('local', 'payments.dlq', 1, 10, 50);
    expect(c.messages().map(m => m.offset)).toEqual([10, 11]);
    expect(c.hasMore()).toBe(true);
  });

  it('Load More continues from nextOffset, appends, and stops when hasMore is false', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages
      .mockReturnValueOnce(of(page(1, [10, 11], 12, true)))
      .mockReturnValueOnce(of(page(1, [12], 13, false)));

    const c = create();
    c.loadMore();

    expect(api.getMessages).toHaveBeenLastCalledWith('local', 'payments.dlq', 1, 12, 50);
    expect(c.messages().map(m => m.offset)).toEqual([10, 11, 12]);
    expect(c.hasMore()).toBe(false);

    c.loadMore(); // no-op once exhausted
    expect(api.getMessages).toHaveBeenCalledTimes(2);
  });

  it('switching partition replaces the list instead of mixing partitions', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages
      .mockReturnValueOnce(of(page(1, [10, 11, 12], 13, false)))
      .mockReturnValueOnce(of(page(2, [0], 1, false)));

    const c = create();
    c.selectPartition(2);

    expect(api.getMessages).toHaveBeenLastCalledWith('local', 'payments.dlq', 2, 0, 50);
    expect(c.messages().map(m => m.partition)).toEqual([2]);
  });

  it('shows the backend error message instead of an empty DLQ', () => {
    api.getPartitions.mockReturnValue(throwError(() => new HttpErrorResponse({
      status: 404, error: { status: 404, title: 'Not Found', detail: "Topic 'payments.dlq' does not exist" },
    })));

    const c = create();

    expect(c.error()).toBe("Topic 'payments.dlq' does not exist");
    expect(c.isLoading()).toBe(false);
    expect(api.getMessages).not.toHaveBeenCalled();
  });

  it('redirects to Connect when no connection is configured', () => {
    connection.connect(null);
    create();

    expect(router.navigate).toHaveBeenCalledWith(['/connect']);
    expect(api.getPartitions).not.toHaveBeenCalled();
  });

  it('selects messages across pages and partitions and hands them to Transform in order', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages
      .mockReturnValueOnce(of(page(1, [10, 11, 12], 13, false)))
      .mockReturnValueOnce(of(page(2, [0], 1, false)));

    const c = create();
    c.toggle(c.messages()[2]);
    c.toggle(c.messages()[0]);
    c.selectPartition(2);
    c.toggleAllLoaded();

    expect(c.selectedCount()).toBe(3);
    expect(c.allLoadedSelected()).toBe(true);
    c.transformSelected();

    expect(connection.selectedMessages().map(m => `${m.partition}:${m.offset}`)).toEqual(['1:10', '1:12', '2:0']);
    expect(router.navigate).toHaveBeenCalledWith(['/transform']);
  });

  it('toggling a selected message unselects it', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages.mockReturnValue(of(page(1, [10, 11], 12, false)));

    const c = create();
    c.toggle(c.messages()[0]);
    c.toggle(c.messages()[0]);

    expect(c.selectedCount()).toBe(0);
    expect(c.someLoadedSelected()).toBe(false);
  });

  it('opens Jobs with the current partition prefilled', () => {
    api.getPartitions.mockReturnValue(of(partitions));
    api.getMessages.mockReturnValue(of(page(1, [10], 11, false)));

    create().redrivePartitionAsJob();

    expect(router.navigate).toHaveBeenCalledWith(['/jobs'], { queryParams: { topic: 'payments.dlq', partition: 1 } });
  });
});
