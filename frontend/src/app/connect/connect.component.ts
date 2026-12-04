import { Component, computed, inject, OnInit, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { MatCardModule } from '@angular/material/card';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatSelectModule } from '@angular/material/select';
import { MatAutocompleteModule } from '@angular/material/autocomplete';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { ConnectionService } from '../services/connection.service';
import { ClusterInfo, DlqApiService, apiErrorMessage } from '../services/dlq-api.service';

/**
 * First-run page: pick one of the clusters configured on the backend, check it is reachable
 * (by listing its topics), then pick the DLQ topic to browse.
 */
@Component({
  selector: 'app-connect',
  standalone: true,
  imports: [
    FormsModule,
    MatCardModule,
    MatButtonModule,
    MatIconModule,
    MatFormFieldModule,
    MatInputModule,
    MatSelectModule,
    MatAutocompleteModule,
    MatProgressSpinnerModule,
  ],
  templateUrl: './connect.component.html',
  styleUrl: './connect.component.scss'
})
export class ConnectComponent implements OnInit {
  private api = inject(DlqApiService);
  private connectionService = inject(ConnectionService);
  private router = inject(Router);

  readonly clusters = signal<ClusterInfo[]>([]);
  readonly cluster = signal<string | null>(null);
  readonly topics = signal<string[]>([]);
  readonly topic = signal('');
  readonly loadingClusters = signal(true);
  readonly loadingTopics = signal(false);
  readonly error = signal<string | null>(null);

  readonly selectedCluster = computed(() => this.clusters().find(c => c.name === this.cluster()) ?? null);
  /** Topics matching what's typed; DLQ-looking names first. */
  readonly topicOptions = computed(() => {
    const query = this.topic().toLowerCase();
    const isDlq = (t: string) => /dlq|dlt|dead|error|retry/i.test(t) ? 0 : 1;
    return this.topics()
      .filter(t => t.toLowerCase().includes(query))
      .sort((a, b) => isDlq(a) - isDlq(b) || a.localeCompare(b))
      .slice(0, 50);
  });
  readonly canConnect = computed(() => !!this.cluster() && this.topic().trim().length > 0);

  ngOnInit() {
    const previous = this.connectionService.getConnection();
    this.api.getClusters().subscribe({
      next: clusters => {
        this.clusters.set(clusters);
        this.loadingClusters.set(false);
        const initial = clusters.find(c => c.name === previous?.cluster) ?? (clusters.length === 1 ? clusters[0] : null);
        if (initial) {
          this.selectCluster(initial.name);
        }
        if (previous?.topicName) {
          this.topic.set(previous.topicName);
        }
      },
      error: err => {
        this.loadingClusters.set(false);
        this.error.set(apiErrorMessage(err));
      },
    });
  }

  selectCluster(name: string) {
    this.cluster.set(name);
    this.topics.set([]);
    this.error.set(null);
    this.loadingTopics.set(true);
    this.api.getTopics(name).subscribe({
      next: topics => {
        this.topics.set(topics);
        this.loadingTopics.set(false);
      },
      error: err => {
        this.loadingTopics.set(false);
        this.error.set(apiErrorMessage(err));
      },
    });
  }

  connect() {
    const cluster = this.cluster();
    const topicName = this.topic().trim();
    if (!cluster || !topicName) return;
    this.connectionService.connect({ cluster, topicName });
    this.router.navigate(['/browse']);
  }
}
