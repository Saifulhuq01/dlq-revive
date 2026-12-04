import { Injectable, signal } from '@angular/core';
import { DlqMessage } from './dlq-api.service';

export interface ConnectionConfig {
  /** Name of a cluster configured on the backend (GET /dlq/clusters). */
  cluster: string;
  topicName: string;
}

const STORAGE_KEY = 'dlq-revive.connection';

@Injectable({
  providedIn: 'root'
})
export class ConnectionService {
  private currentConnection = signal<ConnectionConfig | null>(ConnectionService.restore());
  /** Messages picked in Browse for transform + redrive (same topic, any partitions). */
  readonly selectedMessages = signal<DlqMessage[]>([]);

  connect(config: ConnectionConfig | null) {
    this.currentConnection.set(config);
    try {
      if (config) {
        sessionStorage.setItem(STORAGE_KEY, JSON.stringify(config));
      } else {
        sessionStorage.removeItem(STORAGE_KEY);
      }
    } catch {
      // storage unavailable (private mode etc.): the connection just won't survive a reload
    }
  }

  getConnection() {
    return this.currentConnection();
  }

  setSelectedMessages(messages: DlqMessage[]) {
    this.selectedMessages.set([...messages]);
  }

  /** Survive a page reload within the tab, so deep links like /browse keep working. */
  private static restore(): ConnectionConfig | null {
    try {
      const saved = JSON.parse(sessionStorage.getItem(STORAGE_KEY) ?? 'null');
      return saved?.cluster && saved?.topicName ? saved : null;
    } catch {
      return null;
    }
  }
}
