import { computed, Injectable, inject, signal } from '@angular/core';
import { HttpClient, HttpHeaders } from '@angular/common/http';
import { Observable, map, tap } from 'rxjs';

export interface CurrentUser {
  username: string;
  /** Expanded: an OPERATOR also has VIEWER, an ADMIN has all three. */
  roles: string[];
}

const STORAGE_KEY = 'dlq-revive.auth';

/**
 * HTTP Basic credentials for the stateless API. Kept in sessionStorage only, so they are
 * gone when the tab closes; nothing is ever written to localStorage or a cookie.
 */
@Injectable({ providedIn: 'root' })
export class AuthService {
  private http = inject(HttpClient);

  private readonly credentials = signal<string | null>(null);
  readonly user = signal<CurrentUser | null>(null);
  readonly canRedrive = computed(() => this.user()?.roles.includes('OPERATOR') ?? false);
  readonly isAdmin = computed(() => this.user()?.roles.includes('ADMIN') ?? false);

  constructor() {
    try {
      const saved = JSON.parse(sessionStorage.getItem(STORAGE_KEY) ?? 'null');
      if (saved?.credentials && saved?.user) {
        this.credentials.set(saved.credentials);
        this.user.set(saved.user);
      }
    } catch {
      // storage unavailable or corrupt: start signed out
    }
  }

  /** Value for the Authorization header, or null when signed out. */
  authorization(): string | null {
    const c = this.credentials();
    return c ? `Basic ${c}` : null;
  }

  login(username: string, password: string): Observable<CurrentUser> {
    const credentials = btoa(unescape(encodeURIComponent(`${username}:${password}`)));
    const headers = new HttpHeaders({ Authorization: `Basic ${credentials}` });
    return this.http.get<CurrentUser>('/dlq/me', { headers }).pipe(
      tap(user => {
        this.credentials.set(credentials);
        this.user.set(user);
        try {
          sessionStorage.setItem(STORAGE_KEY, JSON.stringify({ credentials, user }));
        } catch {
          // fine: the sign-in just won't survive a reload
        }
      }),
      map(user => user),
    );
  }

  logout() {
    this.credentials.set(null);
    this.user.set(null);
    try {
      sessionStorage.removeItem(STORAGE_KEY);
    } catch {
      // ignore
    }
  }
}
