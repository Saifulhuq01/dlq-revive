import { Injectable, inject, NgZone } from '@angular/core';
import { HttpClient, HttpParams } from '@angular/common/http';
import { Observable } from 'rxjs';

export interface DlqMessage {
  topic: string;
  partition: number;
  offset: number;
  key: string;
  value: string;
  timestamp: number;
  headers: Record<string, string | null>;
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
  private baseUrl = 'http://localhost:8080/dlq';

  getPartitions(bootstrapServers: string, topic: string): Observable<PartitionSummary[]> {
    const params = new HttpParams().set('bootstrapServers', bootstrapServers);
    return this.http.get<PartitionSummary[]>(`${this.baseUrl}/${encodeURIComponent(topic)}/partitions`, { params });
  }

  getMessages(
    bootstrapServers: string,
    topic: string,
    partition: number = 0,
    fromOffset: number = 0,
    limit: number = 50
  ): Observable<MessagePage> {
    const params = new HttpParams()
      .set('bootstrapServers', bootstrapServers)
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

  getAuditTrail(topic?: string, action?: string): Observable<AuditEntry[]> {
    let params = new HttpParams();
    if (topic) params = params.set('topic', topic);
    if (action) params = params.set('action', action);
    return this.http.get<AuditEntry[]>(`${this.baseUrl}/audit`, { params });
  }

  executeRedrive(request: RedriveRequest): Observable<RedriveSummary> {
    return this.http.post<RedriveSummary>(`${this.baseUrl}/redrive`, request);
  }

  streamRedrive(request: RedriveRequest): Observable<any> {
    return new Observable<any>(observer => {
      fetch(`${this.baseUrl}/redrive/stream`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json'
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
  topic: string;
  messageCount: number;
  user: string;
  timestamp: string;
  sessionId: string;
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
  bootstrapServers: string;
  targetTopic: string;
  expression: string | null;
  messages: RedriveMessage[];
  user: string;
  sessionId: string;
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
