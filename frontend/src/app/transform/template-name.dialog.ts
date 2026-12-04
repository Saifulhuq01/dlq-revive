import { Component, inject, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { MAT_DIALOG_DATA, MatDialogModule, MatDialogRef } from '@angular/material/dialog';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';

/** Asks for a template name. Closes with the trimmed name, or undefined when cancelled. */
@Component({
  selector: 'app-template-name-dialog',
  standalone: true,
  imports: [FormsModule, MatDialogModule, MatButtonModule, MatFormFieldModule, MatInputModule],
  template: `
    <h2 mat-dialog-title>Save template</h2>
    <form (ngSubmit)="save()">
      <mat-dialog-content>
        <p class="hint">Templates are shared with everyone on this DLQ Revive server.</p>
        <mat-form-field appearance="outline" class="full-width">
          <mat-label>Name</mat-label>
          <input matInput name="name" [ngModel]="name()" (ngModelChange)="name.set($event)"
                 maxlength="255" required cdkFocusInitial autocomplete="off">
        </mat-form-field>
        <code class="expression">{{ data.expression }}</code>
      </mat-dialog-content>
      <mat-dialog-actions align="end">
        <button mat-button type="button" mat-dialog-close>Cancel</button>
        <button mat-flat-button color="primary" type="submit" [disabled]="!name().trim()">Save</button>
      </mat-dialog-actions>
    </form>
  `,
  styles: [`
    .full-width { width: 100%; min-width: 320px; }
    .hint { margin-top: 0; color: var(--mat-sys-on-surface-variant); }
    .expression { display: block; white-space: pre-wrap; word-break: break-all; font-size: 0.85rem; }
  `],
})
export class TemplateNameDialog {
  readonly data = inject<{ expression: string }>(MAT_DIALOG_DATA);
  private ref = inject(MatDialogRef<TemplateNameDialog, string>);
  readonly name = signal('');

  save() {
    const name = this.name().trim();
    if (name) {
      this.ref.close(name);
    }
  }
}
