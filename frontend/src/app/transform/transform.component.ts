import { Component, computed, DestroyRef, inject, OnInit, signal } from '@angular/core';
import { NgClass } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { Router, RouterLink } from '@angular/router';
import { Subscription } from 'rxjs';
import { MatCardModule } from '@angular/material/card';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatSnackBar, MatSnackBarModule } from '@angular/material/snack-bar';
import { MatSelectModule } from '@angular/material/select';
import { MatDialog, MatDialogModule } from '@angular/material/dialog';

import {
  DlqApiService, DlqMessage, RedriveRequest, RedriveSummary, TransformTemplate, apiErrorMessage, formatLabel,
  isTransformable,
} from '../services/dlq-api.service';
import { ConnectionService } from '../services/connection.service';
import { AuthService } from '../auth/auth.service';
import { TemplateNameDialog } from './template-name.dialog';

interface RedriveProgress {
  produced: number;
  skipped: number;
  failed: number;
  status?: string;
  reason?: string;
}

/**
 * Write a JSONata transform against one of the selected messages, then redrive all
 * selected messages (with the transform applied) to a target topic.
 */
@Component({
  selector: 'app-transform',
  standalone: true,
  imports: [
    NgClass,
    FormsModule,
    RouterLink,
    MatCardModule,
    MatButtonModule,
    MatIconModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressSpinnerModule,
    MatProgressBarModule,
    MatSnackBarModule,
    MatSelectModule,
    MatDialogModule,
  ],
  templateUrl: './transform.component.html',
  styleUrl: './transform.component.scss'
})
export class TransformComponent implements OnInit {
  private router = inject(Router);
  private connectionService = inject(ConnectionService);
  private dlqApi = inject(DlqApiService);
  private snackBar = inject(MatSnackBar);
  private dialog = inject(MatDialog);
  private destroyRef = inject(DestroyRef);
  readonly auth = inject(AuthService);

  readonly messages = this.connectionService.selectedMessages;
  readonly sampleIndex = signal(0);
  readonly sample = computed<DlqMessage | null>(() => this.messages()[this.sampleIndex()] ?? null);
  readonly originalInput = computed(() => pretty(this.sample()?.value ?? ''));
  readonly sampleFormat = computed(() => {
    const s = this.sample();
    return s ? formatLabel(s) : null;
  });
  /** Selected messages whose value cannot be transformed (binary, Protobuf, tombstones). */
  readonly untransformable = computed(() => this.messages().filter(m => !isTransformable(m)).length);
  readonly hasAvro = computed(() => this.messages().some(m => m.valueFormat === 'AVRO'));
  readonly partitionsLabel = computed(() => [...new Set(this.messages().map(m => m.partition))].join(', '));

  readonly expression = signal('$');
  readonly transformedOutput = signal('');
  readonly isValid = signal<boolean | null>(null);
  readonly errorMsg = signal<string | null>(null);
  readonly isLoading = signal(false);

  readonly templates = signal<TransformTemplate[]>([]);
  readonly selectedTemplateId = signal<string | null>(null);
  readonly selectedTemplate = computed(() => this.templates().find(t => t.id === this.selectedTemplateId()) ?? null);
  readonly canDeleteTemplate = computed(() => {
    const t = this.selectedTemplate();
    return !!t && this.auth.canRedrive() && (this.auth.isAdmin() || t.createdBy === this.auth.user()?.username);
  });
  readonly isSaving = signal(false);

  readonly targetTopic = signal('');
  readonly isRedriving = signal(false);
  readonly redriveProgress = signal<RedriveProgress | null>(null);
  readonly redriveSummary = signal<RedriveSummary | null>(null);
  readonly redriveError = signal<string | null>(null);
  readonly progressPercent = computed(() => {
    const p = this.redriveProgress();
    const total = this.messages().length;
    return p && total ? Math.round(100 * (p.produced + p.skipped + p.failed) / total) : 0;
  });

  private previewRequest?: Subscription;
  private redriveRequest?: Subscription;

  ngOnInit() {
    if (this.messages().length === 0) {
      this.router.navigate(['/browse']);
      return;
    }
    this.destroyRef.onDestroy(() => {
      this.previewRequest?.unsubscribe();
      this.redriveRequest?.unsubscribe();
    });
    this.loadTemplates();
  }

  loadTemplates() {
    this.dlqApi.getTemplates().subscribe({
      next: data => this.templates.set(data),
      error: err => console.error('Failed to load templates', err),
    });
  }

  selectSample(index: number) {
    this.sampleIndex.set(index);
    if (this.isValid() !== null) {
      this.preview();
    }
  }

  onTemplateSelected(templateId: string) {
    this.selectedTemplateId.set(templateId);
    const template = this.selectedTemplate();
    if (template) {
      this.expression.set(template.expression);
      this.preview();
    }
  }

  saveTemplate() {
    const expression = this.expression().trim();
    if (!expression) return;
    this.dialog.open(TemplateNameDialog, { data: { expression } }).afterClosed().subscribe(name => {
      if (!name) return;
      this.isSaving.set(true);
      this.dlqApi.saveTemplate(name, expression).subscribe({
        next: saved => {
          this.templates.update(list => [saved, ...list]);
          this.selectedTemplateId.set(null);
          this.isSaving.set(false);
          this.snackBar.open(`Template "${saved.name}" saved`, 'Close', { duration: 3000 });
        },
        error: err => {
          this.isSaving.set(false);
          this.snackBar.open(apiErrorMessage(err, 'Failed to save template'), 'Close', { duration: 6000 });
        },
      });
    });
  }

  deleteTemplate() {
    const t = this.selectedTemplate();
    if (!t?.id || !confirm(`Delete the template "${t.name}" for everyone?`)) return;
    this.dlqApi.deleteTemplate(t.id).subscribe({
      next: () => {
        this.templates.update(list => list.filter(x => x.id !== t.id));
        this.selectedTemplateId.set(null);
        this.snackBar.open(`Template "${t.name}" deleted`, 'Close', { duration: 3000 });
      },
      error: err => this.snackBar.open(apiErrorMessage(err, 'Failed to delete template'), 'Close', { duration: 6000 }),
    });
  }

  preview() {
    if (!this.expression().trim()) return;
    this.previewRequest?.unsubscribe();
    this.isLoading.set(true);
    this.errorMsg.set(null);

    this.previewRequest = this.dlqApi.previewTransform(this.expression(), this.sample()?.value ?? '').subscribe({
      next: res => {
        this.isLoading.set(false);
        this.isValid.set(res.valid);
        if (res.valid) {
          this.transformedOutput.set(pretty(res.output ?? ''));
        } else {
          this.transformedOutput.set('');
          this.errorMsg.set(res.error || 'Unknown transformation error');
        }
      },
      error: err => {
        this.isLoading.set(false);
        this.isValid.set(false);
        this.transformedOutput.set('');
        this.errorMsg.set(apiErrorMessage(err, 'Preview failed'));
      },
    });
  }

  copyExpression() {
    navigator.clipboard?.writeText(this.expression()).then(() =>
      this.snackBar.open('Expression copied', 'Close', { duration: 2000 }));
  }

  executeRedrive() {
    const target = this.targetTopic().trim();
    const messages = this.messages();
    if (!target || messages.length === 0) return;
    const expression = this.expression().trim();
    const request: RedriveRequest = {
      cluster: this.connectionService.getConnection()?.cluster || 'local',
      targetTopic: target,
      expression: expression && expression !== '$' ? expression : null,
      messages: messages.map(m => ({ topic: m.topic, partition: m.partition, offset: m.offset })),
    };

    this.isRedriving.set(true);
    this.redriveSummary.set(null);
    this.redriveError.set(null);
    this.redriveProgress.set({ produced: 0, skipped: 0, failed: 0, status: 'STARTING' });

    this.redriveRequest = this.dlqApi.streamRedrive(request).subscribe({
      next: event => {
        if (event.type === 'progress') {
          this.redriveProgress.set(event.data);
        } else if (event.type === 'error') {
          this.redriveError.set(event.data?.message || 'Redrive aborted');
        } else if (event.type === 'complete') {
          const summary: RedriveSummary = event.data;
          this.redriveSummary.set(summary);
          this.isRedriving.set(false);
          this.snackBar.open(
            `Redrive complete: ${summary.produced} produced, ${summary.skipped} skipped, ${summary.failed} failed`,
            'Close', { duration: 5000 });
        }
      },
      error: err => {
        this.isRedriving.set(false);
        this.redriveError.set(err.message || 'Redrive failed');
      },
      complete: () => this.isRedriving.set(false),
    });
  }
}

function pretty(value: string): string {
  try {
    return JSON.stringify(JSON.parse(value), null, 2);
  } catch {
    return value;
  }
}
