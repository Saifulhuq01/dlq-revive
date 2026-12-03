import { Routes } from '@angular/router';
import { ConnectComponent } from './connect/connect.component';
import { BrowseComponent } from './browse/browse.component';
import { TransformComponent } from './transform/transform.component';
import { AuditComponent } from './audit/audit.component';
import { JobsComponent } from './jobs/jobs.component';
import { LoginComponent } from './login/login.component';
import { authGuard } from './auth/auth.guard';

export const routes: Routes = [
  { path: '', redirectTo: 'connect', pathMatch: 'full' },
  { path: 'login', component: LoginComponent, title: 'Sign in · DLQ Revive' },
  { path: 'connect', component: ConnectComponent, canActivate: [authGuard], title: 'Connect · DLQ Revive' },
  { path: 'browse', component: BrowseComponent, canActivate: [authGuard], title: 'Browse · DLQ Revive' },
  { path: 'transform', component: TransformComponent, canActivate: [authGuard], title: 'Transform · DLQ Revive' },
  { path: 'jobs', component: JobsComponent, canActivate: [authGuard], title: 'Jobs · DLQ Revive' },
  { path: 'audit', component: AuditComponent, canActivate: [authGuard], title: 'Audit · DLQ Revive' },
  { path: '**', redirectTo: 'connect' },
];
