import { TestBed } from '@angular/core/testing';
import { HttpClient, provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { provideRouter, Router } from '@angular/router';
import { vi } from 'vitest';

import { authInterceptor } from './auth.interceptor';
import { AuthService } from './auth.service';

describe('authInterceptor + AuthService', () => {
  let http: HttpClient;
  let backend: HttpTestingController;
  let auth: AuthService;

  beforeEach(() => {
    sessionStorage.clear();
    TestBed.configureTestingModule({
      providers: [
        provideRouter([]),
        provideHttpClient(withInterceptors([authInterceptor])),
        provideHttpClientTesting(),
      ],
    });
    http = TestBed.inject(HttpClient);
    backend = TestBed.inject(HttpTestingController);
    auth = TestBed.inject(AuthService);
  });

  afterEach(() => backend.verify());

  it('logs in via /dlq/me and then sends Basic credentials on every API call', () => {
    let roles: string[] = [];
    auth.login('otto', 'pä55').subscribe(u => (roles = u.roles));
    const login = backend.expectOne('/dlq/me');
    expect(login.request.headers.get('Authorization')).toBe('Basic ' + btoa('otto:pÃ¤55'));
    login.flush({ username: 'otto', roles: ['OPERATOR', 'VIEWER'] });

    expect(roles).toEqual(['OPERATOR', 'VIEWER']);
    expect(auth.canRedrive()).toBe(true);

    http.get('/dlq/clusters').subscribe();
    const call = backend.expectOne('/dlq/clusters');
    expect(call.request.headers.get('Authorization')).toMatch(/^Basic /);
    expect(call.request.headers.get('X-Requested-With')).toBe('XMLHttpRequest');
    call.flush([]);
  });

  it('a 401 on a normal call signs out and goes to /login', () => {
    const navigate = vi.spyOn(TestBed.inject(Router), 'navigate').mockResolvedValue(true);
    auth.login('vera', 'x').subscribe();
    backend.expectOne('/dlq/me').flush({ username: 'vera', roles: ['VIEWER'] });
    expect(auth.canRedrive()).toBe(false);

    http.get('/dlq/clusters').subscribe({ error: () => undefined });
    backend.expectOne('/dlq/clusters').flush({ status: 401 }, { status: 401, statusText: 'Unauthorized' });

    expect(auth.user()).toBeNull();
    expect(navigate).toHaveBeenCalledWith(['/login'], expect.anything());
  });

  it('a failed login does not redirect and stays signed out', () => {
    const navigate = vi.spyOn(TestBed.inject(Router), 'navigate');
    auth.login('vera', 'wrong').subscribe({ error: () => undefined });
    backend.expectOne('/dlq/me').flush({ status: 401 }, { status: 401, statusText: 'Unauthorized' });

    expect(auth.user()).toBeNull();
    expect(navigate).not.toHaveBeenCalled();
  });
});
