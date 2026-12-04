import { HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { inject } from '@angular/core';
import { Router } from '@angular/router';
import { catchError, throwError } from 'rxjs';
import { AuthService } from './auth.service';

/**
 * Adds the signed-in user's credentials to API calls. X-Requested-With stops the backend from
 * sending a Basic challenge, so the browser never shows its own login popup. A 401 on any call
 * other than the login itself means the session is no longer valid: sign out and go to /login.
 */
export const authInterceptor: HttpInterceptorFn = (req, next) => {
  const auth = inject(AuthService);
  const router = inject(Router);
  if (!req.url.startsWith('/dlq')) {
    return next(req);
  }

  let headers = req.headers.set('X-Requested-With', 'XMLHttpRequest');
  const authorization = auth.authorization();
  if (authorization && !headers.has('Authorization')) {
    headers = headers.set('Authorization', authorization);
  }
  const isLogin = req.url === '/dlq/me' && req.headers.has('Authorization');

  return next(req.clone({ headers })).pipe(
    catchError((err: HttpErrorResponse) => {
      if (err.status === 401 && !isLogin) {
        auth.logout();
        router.navigate(['/login'], { queryParams: { returnUrl: router.url } });
      }
      return throwError(() => err);
    }),
  );
};
