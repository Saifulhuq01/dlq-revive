import { Component, inject, OnInit, signal } from '@angular/core';
import { DatePipe } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { MatCardModule } from '@angular/material/card';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatTableModule } from '@angular/material/table';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';

import { DlqApiService, AuditEntry, apiErrorMessage } from '../services/dlq-api.service';

@Component({
  selector: 'app-audit',
  standalone: true,
  imports: [
    DatePipe,
    FormsModule,
    MatCardModule,
    MatButtonModule,
    MatIconModule,
    MatTableModule,
    MatFormFieldModule,
    MatInputModule,
    MatSelectModule,
    MatProgressSpinnerModule
  ],
  templateUrl: './audit.component.html',
  styleUrl: './audit.component.scss'
})
export class AuditComponent implements OnInit {
  private dlqApi = inject(DlqApiService);

  readonly actions = ['BROWSE', 'PREVIEW', 'REDRIVE', 'REDRIVE_JOB', 'DRY_RUN', 'TEMPLATE_SAVE', 'TEMPLATE_DELETE'];
  readonly displayedColumns = ['timestamp', 'user', 'action', 'where', 'outcome', 'detail'];

  readonly entries = signal<AuditEntry[]>([]);
  readonly loading = signal(false);
  readonly error = signal<string | null>(null);

  readonly filterTopic = signal('');
  readonly filterAction = signal('');
  readonly filterUser = signal('');

  ngOnInit() {
    this.load();
  }

  load() {
    this.loading.set(true);
    this.error.set(null);
    this.dlqApi.getAuditTrail({
      topic: this.filterTopic().trim() || undefined,
      action: this.filterAction() || undefined,
      user: this.filterUser().trim() || undefined,
    }).subscribe({
      next: data => {
        this.entries.set(data);
        this.loading.set(false);
      },
      error: err => {
        this.error.set(apiErrorMessage(err, 'Failed to load the audit trail'));
        this.loading.set(false);
      }
    });
  }

  clearFilters() {
    this.filterTopic.set('');
    this.filterAction.set('');
    this.filterUser.set('');
    this.load();
  }

  hasOutcome(e: AuditEntry): boolean {
    return e.produced !== null || e.skipped !== null || e.failed !== null;
  }
}
