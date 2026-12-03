import { Component, computed, inject, OnDestroy, OnInit, signal } from '@angular/core';
import { DatePipe } from '@angular/common';
import { HttpErrorResponse } from '@angular/common/http';
import { Router } from '@angular/router';
import { Subscription } from 'rxjs';
import { MatCardModule } from '@angular/material/card';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatTableModule } from '@angular/material/table';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatSelectModule } from '@angular/material/select';
import { MatCheckboxModule } from '@angular/material/checkbox';
import { DlqApiService, DlqMessage, PartitionSummary, apiErrorMessage, formatLabel } from '../services/dlq-api.service';
import { ConnectionConfig, ConnectionService } from '../services/connection.service';

/**
 * Paginated DLQ browser: pick a partition, read it page by page using the
 * nextOffset/hasMore returned by the backend (never streams the whole topic).
 * Messages can be selected (across pages and partitions) for transform + redrive;
 * a whole partition goes to a background job instead.
 */
@Component({
  selector: 'app-browse',
  standalone: true,
  imports: [
    DatePipe,
    MatCardModule,
    MatButtonModule,
    MatIconModule,
    MatTableModule,
    MatProgressSpinnerModule,
    MatFormFieldModule,
    MatSelectModule,
    MatCheckboxModule,
  ],
  templateUrl: './browse.component.html',
  styleUrl: './browse.component.scss'
})
export class BrowseComponent implements OnInit, OnDestroy {
  private dlqApi = inject(DlqApiService);
  private connectionService = inject(ConnectionService);
  private router = inject(Router);

  readonly pageSize = 50;
  /** Must match max-messages-per-request on the server (default 1000). */
  readonly maxSelection = 1000;
  readonly displayedColumns = ['select', 'offset', 'partition', 'key', 'value', 'timestamp', 'actions'];

  readonly topicName = signal('');
  readonly partitions = signal<PartitionSummary[]>([]);
  readonly selectedPartition = signal<number | null>(null);
  readonly messages = signal<DlqMessage[]>([]);
  readonly nextOffset = signal(0);
  readonly hasMore = signal(false);
  readonly isLoading = signal(false);
  readonly error = signal<string | null>(null);
  /** Selected messages keyed by "partition:offset". */
  readonly selection = signal<Map<string, DlqMessage>>(new Map());
  readonly selectedCount = computed(() => this.selection().size);
  readonly allLoadedSelected = computed(
    () => this.messages().length > 0 && this.messages().every(m => this.selection().has(keyOf(m)))
  );
  readonly someLoadedSelected = computed(
    () => !this.allLoadedSelected() && this.messages().some(m => this.selection().has(keyOf(m)))
  );

  readonly selectedSummary = computed(
    () => this.partitions().find(p => p.partition === this.selectedPartition()) ?? null
  );
  readonly totalMessages = computed(
    () => this.partitions().reduce((sum, p) => sum + p.messageCount, 0)
  );

  private config: ConnectionConfig | null = null;
  private partitionsRequest?: Subscription;
  private pageRequest?: Subscription;

  ngOnInit() {
    this.config = this.connectionService.getConnection();
    if (!this.config) {
      this.router.navigate(['/connect']);
      return;
    }
    this.topicName.set(this.config.topicName);
    this.refresh();
  }

  ngOnDestroy() {
    this.partitionsRequest?.unsubscribe();
    this.pageRequest?.unsubscribe();
  }

  /** Reloads partition offsets, keeps the current partition if it still exists, then reloads page 1. */
  refresh() {
    if (!this.config) return;
    this.partitionsRequest?.unsubscribe();
    this.isLoading.set(true);
    this.error.set(null);

    this.partitionsRequest = this.dlqApi
      .getPartitions(this.config.cluster, this.config.topicName)
      .subscribe({
        next: parts => {
          this.partitions.set(parts);
          const current = this.selectedPartition();
          if (!parts.some(p => p.partition === current)) {
            const firstWithMessages = parts.find(p => p.messageCount > 0) ?? parts[0];
            this.selectedPartition.set(firstWithMessages?.partition ?? null);
          }
          this.loadFirstPage();
        },
        error: err => this.fail(err),
      });
  }

  selectPartition(partition: number) {
    this.selectedPartition.set(partition);
    this.loadFirstPage();
  }

  loadMore() {
    if (this.hasMore() && !this.isLoading()) {
      this.loadPage(this.nextOffset());
    }
  }

  private loadFirstPage() {
    this.messages.set([]);
    this.hasMore.set(false);
    const summary = this.selectedSummary();
    if (!summary) {
      this.isLoading.set(false);
      return;
    }
    this.loadPage(summary.beginningOffset);
  }

  private loadPage(fromOffset: number) {
    const partition = this.selectedPartition();
    if (!this.config || partition === null) return;

    this.pageRequest?.unsubscribe(); // a newer request (e.g. partition switch) wins
    this.isLoading.set(true);
    this.error.set(null);

    this.pageRequest = this.dlqApi
      .getMessages(this.config.cluster, this.config.topicName, partition, fromOffset, this.pageSize)
      .subscribe({
        next: page => {
          this.messages.update(existing => [...existing, ...page.messages]);
          this.nextOffset.set(page.nextOffset);
          this.hasMore.set(page.hasMore);
          this.isLoading.set(false);
        },
        error: err => this.fail(err),
      });
  }

  private fail(err: HttpErrorResponse) {
    console.error('Browse request failed', err);
    this.error.set(apiErrorMessage(err));
    this.isLoading.set(false);
  }

  isSelected(msg: DlqMessage): boolean {
    return this.selection().has(keyOf(msg));
  }

  toggle(msg: DlqMessage) {
    this.selection.update(current => {
      const next = new Map(current);
      if (next.has(keyOf(msg))) {
        next.delete(keyOf(msg));
      } else if (next.size < this.maxSelection) {
        next.set(keyOf(msg), msg);
      }
      return next;
    });
  }

  /** Selects every loaded message in this partition, or clears them if all are selected. */
  toggleAllLoaded() {
    const selectAll = !this.allLoadedSelected();
    this.selection.update(current => {
      const next = new Map(current);
      for (const m of this.messages()) {
        if (!selectAll) {
          next.delete(keyOf(m));
        } else if (next.size < this.maxSelection) {
          next.set(keyOf(m), m);
        }
      }
      return next;
    });
  }

  clearSelection() {
    this.selection.set(new Map());
  }

  /** Opens Transform with the selected messages, in partition/offset order. */
  transformSelected() {
    const selected = [...this.selection().values()]
      .sort((a, b) => a.partition - b.partition || a.offset - b.offset);
    if (selected.length === 0) return;
    this.connectionService.setSelectedMessages(selected);
    this.router.navigate(['/transform']);
  }

  /** Opens Jobs with this partition prefilled. */
  redrivePartitionAsJob() {
    const partition = this.selectedPartition();
    this.router.navigate(['/jobs'], {
      queryParams: { topic: this.topicName(), ...(partition !== null ? { partition } : {}) },
    });
  }

  readonly formatLabel = formatLabel;

  truncateValue(value: string | null): string {
    if (!value) return '';
    return value.length > 100 ? value.substring(0, 100) + '...' : value;
  }

  transform(msg: DlqMessage) {
    this.connectionService.setSelectedMessages([msg]);
    this.router.navigate(['/transform']);
  }
}

function keyOf(msg: DlqMessage): string {
  return `${msg.partition}:${msg.offset}`;
}
