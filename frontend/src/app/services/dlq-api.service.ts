import { Injectable, inject, NgZone } from '@angular/core';
import { HttpClient, HttpParams } from '@angular/common/http';
import { Observable } from 'rxjs';
import { AuthService } from '../auth/auth.service';

export type ValueFormat = 'NULL' | 'TEXT' | 'AVRO' | 'JSON_SCHEMA' | 'PROTOBUF' | 'BINARY';

export interface DlqMessage {
  topic: string;
  partition: number;
  offset: number;
  /** Decoded for display; see keyFormat. */
  key: string | null;
  /** JSON for Avro / JSON Schema, the text for TEXT, base64 for PROTOBUF / BINARY, null for a tombstone. */
  value: string | null;
  timestamp: number;
  headers: Record<string, string | null>;
  valueFormat?: ValueFormat;
  valueSchemaId?: number | null;
  /** Why the value is shown as base64 although it looked decodable. */
  valueNote?: string | null;
  keyFormat?: ValueFormat;
}

/** Short label for a non-text value format, or null for plain text. */
export function formatLabel(msg: Pick<DlqMessage, 'valueFormat' | 'valueSchemaId'>): string | null {
  const id = msg.valueSchemaId != null ? ` #${msg.valueSchemaId}` : '';
  switch (msg.valueFormat) {
    case 'AVRO': return `Avro${id}`;
    case 'JSON_SCHEMA': return `JSON Schema${id}`;
    case 'PROTOBUF': return `Protobuf${id}`;
    case 'BINARY': return 'binary · base64';
    case 'NULL': return 'tombstone';
    default: return null;
  }
}

/** Whether a JSONata transform can be applied to this message's value. */
export function isTransformable(msg: Pick<DlqMessage, 'valueFormat'>): boolean {
  return !msg.valueFormat || msg.valueFormat === 'TEXT' || msg.valueFormat === 'AVRO' || msg.valueFormat === 'JSON_SCHEMA';
}

export interface ClusterInfo {
  name: string;
  bootstrapServers: string;
  /** Whether a Schema Registry is configured for this cluster. */
  schemaRegistry?: boolean;
}
export interface PartitionSummary {
  partition: number;
  beginningOffset: number;
  endOffset: number;
  messageCount: number;
}
export interface MessagePage {
  topic: string;
  partition: number;
  fromOffset: number;
  nextOffset: number;
  beginningOffset: number;
  endOffset: number;
  hasMore: boolean;
  messages: DlqMessage[];
}
export interface TransformPreviewResponse {
  input: string;
  output: string | null;
  valid: boolean;
  error: string | null;
}
export interface TransformTemplate {
  id?: string;
  name: string;
  expression: string;
  createdBy?: string;
}

/**
 * Human-readable message from a failed API call. The backend returns RFC 7807
 * problem+json, so the message is in `detail`.
 */
export function apiErrorMessage(err: { status?: number; error?: any; message?: string }, fallback = 'Request failed'): string {
  if (err.status === 0) {
    return 'Cannot reach the DLQ Revive backend. Is it running?';
  }
  const body = err.error;
  return body?.detail || body?.message || body?.title || err.message || fallback;
}

@Injectable({
  providedIn: 'root'
})
export class DlqApiService {
  private http = inject(HttpClient);
  private zone = inject(NgZone);
  private auth = inject(AuthService);
  /** Same origin: nginx (Docker) or the ng serve proxy forwards /dlq to the backend. */
  private baseUrl = '/dlq';

  getClusters(): Observable<ClusterInfo[]> {
    return this.http.get<ClusterInfo[]>(`${this.baseUrl}/clusters`);
  }

  /** Topic names on a cluster. Also the "test connection" call. */
  getTopics(cluster: string): Observable<string[]> {
    return this.http.get<string[]>(`${this.baseUrl}/clusters/${encodeURIComponent(cluster)}/topics`);
  }

  getPartitions(cluster: string, topic: string): Observable<PartitionSummary[]> {
    const params = new HttpParams().set('cluster', cluster);
    return this.http.get<PartitionSummary[]>(`${this.baseUrl}/${encodeURIComponent(topic)}/partitions`, { params });
  }

  getMessages(
    cluster: string,
    topic: string,
    partition: number = 0,
    fromOffset: number = 0,
    limit: number = 50
  ): Observable<MessagePage> {
    const params = new HttpParams()
      .set('cluster', cluster)
      .set('partition', partition.toString())
      .set('fromOffset', fromOffset.toString())
      .set('limit', limit.toString());

    return this.http.get<MessagePage>(`${this.baseUrl}/${encodeURIComponent(topic)}/messages`, { params });
  }

  previewTransform(expression: string, sampleMessage: string): Observable<TransformPreviewResponse> {
    const payload = { expression, sampleMessage };
    return this.http.post<TransformPreviewResponse>(`${this.baseUrl}/transform/preview`, payload);
  }

  getTemplates(): Observable<TransformTemplate[]> {
    return this.http.get<TransformTemplate[]>(`${this.baseUrl}/templates`);
  }

  saveTemplate(name: string, expression: string): Observable<TransformTemplate> {
    const payload = { name, expression };
    return this.http.post<TransformTemplate>(`${this.baseUrl}/templates`, payload);
  }

  deleteTemplate(id: string): Observable<void> {
    return this.http.delete<void>(`${this.baseUrl}/templates/${encodeURIComponent(id)}`);
  }

  createJob(request: RedriveJobRequest): Observable<RedriveJob> {
    return this.http.post<RedriveJob>(`${this.baseUrl}/jobs`, request);
  }

  getJobs(): Observable<RedriveJob[]> {
    return this.http.get<RedriveJob[]>(`${this.baseUrl}/jobs`);
  }

  getJob(id: string): Observable<RedriveJob> {
    return this.http.get<RedriveJob>(`${this.baseUrl}/jobs/${encodeURIComponent(id)}`);
  }

  cancelJob(id: string): Observable<RedriveJob> {
    return this.http.post<RedriveJob>(`${this.baseUrl}/jobs/${encodeURIComponent(id)}/cancel`, {});
  }

  retryJob(id: string): Observable<RedriveJob> {
    return this.http.post<RedriveJob>(`${this.baseUrl}/jobs/${encodeURIComponent(id)}/retry`, {});
  }

  getAuditTrail(filter: AuditFilter = {}): Observable<AuditEntry[]> {
    let params = new HttpParams();
    if (filter.topic) params = params.set('topic', filter.topic);
    if (filter.action) params = params.set('action', filter.action);
    if (filter.user) params = params.set('user', filter.user);
    return this.http.get<AuditEntry[]>(`${this.baseUrl}/audit`, { params });
  }

  executeRedrive(request: RedriveRequest): Observable<RedriveSummary> {
    return this.http.post<RedriveSummary>(`${this.baseUrl}/redrive`, request);
  }

  streamRedrive(request: RedriveRequest): Observable<any> {
    return new Observable<any>(observer => {
      fetch(`${this.baseUrl}/redrive/stream`, {
        method: 'POST',
        // fetch() bypasses HttpClient interceptors, so add the credentials here.
        headers: {
          'Content-Type': 'application/json',
          'X-Requested-With': 'XMLHttpRequest',
          ...(this.auth.authorization() ? { Authorization: this.auth.authorization()! } : {}),
        },
        body: JSON.stringify(request)
      }).then(async response => {
        if (!response.ok) {
          // Validation / limit / Kafka errors come back as JSON before any stream starts.
          let message = `Redrive failed (HTTP ${response.status})`;
          try {
            const body = await response.json();
            message = body.detail || body.message || body.title || message;
          } catch {
            // non-JSON error body: keep the status message
          }
          this.zone.run(() => observer.error(new Error(message)));
          return;
        }
        const reader = response.body?.getReader();
        const decoder = new TextDecoder();

        let buffer = '';
        const read = () => {
          reader?.read().then(({ done, value }) => {
            if (done) {
              this.zone.run(() => observer.complete());
              return;
            }

            buffer += decoder.decode(value, { stream: true });
            const parts = buffer.split('\n\n');
            buffer = parts.pop() || ''; // Keep the last partial part in the buffer

            for (const chunk of parts) {
              if (!chunk.trim()) continue;

              const lines = chunk.split('\n');
              let eventName = 'message';
              let dataStr = '';

              for (const line of lines) {
                if (line.startsWith('event:')) {
                  eventName = line.replace('event:', '').trim();
                } else if (line.startsWith('data:')) {
                  dataStr = line.replace('data:', '').trim();
                }
              }

              if (dataStr) {
                try {
                  const data = JSON.parse(dataStr);
                  this.zone.run(() => observer.next({ type: eventName, data }));
                } catch (e) {
                  console.error('Error parsing SSE data', dataStr, e);
                }
              }
            }
            read();
          }).catch(err => this.zone.run(() => observer.error(err)));
        }
        read();
      }).catch(err => this.zone.run(() => observer.error(err)));
    });
  }
}

export interface AuditEntry {
  id: number;
  action: string;
  user: string;
  cluster: string | null;
  topic: string | null;
  messageCount: number;
  produced: number | null;
  skipped: number | null;
  failed: number | null;
  detail: string | null;
  timestamp: string;
  sessionId: string | null;
}

export interface AuditFilter {
  topic?: string;
  action?: string;
  user?: string;
}

/** Coordinates only: the server re-reads the original record (key, value bytes, headers) from Kafka. */
export interface RedriveMessage {
  topic: string;
  partition: number;
  offset: number;
}

export interface RedriveError {
  topic: string;
  partition: number;
  offset: number;
  reason: string;
}

export interface RedriveRequest {
  /** Name of a configured cluster; source and target topics are on it. */
  cluster: string;
  targetTopic: string;
  expression: string | null;
  messages: RedriveMessage[];
  /** Optional correlation ID for the audit trail. The user is always the signed-in user. */
  sessionId?: string;
}

export interface RedriveSummary {
  produced: number;
  skipped: number;
  failed: number;
  targetTopic: string;
  sessionId: string;
  /** The first few failures with their reasons. */
  errors: RedriveError[];
}

export interface RedriveJobRequest {
  cluster: string;
  sourceTopic: string;
  /** Empty or null: all partitions. */
  partitions: number[] | null;
  /** Inclusive; null = earliest available. */
  fromOffset: number | null;
  /** Inclusive; null = the end of the partition when the job starts. */
  toOffset: number | null;
  targetTopic: string;
  expression: string | null;
  /** JSONata predicate; only messages for which it is true are redriven. */
  filter: string | null;
  dryRun: boolean;
}

export type JobStatus = 'QUEUED' | 'RUNNING' | 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'INTERRUPTED';

export interface JobSample {
  partition: number;
  offset: number;
  before: string | null;
  after: string | null;
}

export interface RedriveJob extends RedriveJobRequest {
  id: string;
  status: JobStatus;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
  finishedAt: string | null;
  total: number;
  scanned: number;
  produced: number;
  skipped: number;
  failed: number;
  filtered: number;
  error: string | null;
  errors: RedriveError[];
  samples: JobSample[];
}

export function isJobActive(job: { status: JobStatus }): boolean {
  return job.status === 'QUEUED' || job.status === 'RUNNING';
}
