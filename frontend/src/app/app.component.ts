import { Component, ElementRef, OnDestroy, OnInit, ViewChild } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';

import {
  ApiService,
  BatchRun,
  Claim,
  EntityFilters,
  EntityKpis,
  GwpByLob,
  KafkaEventLog,
  LobDetailField,
  MartFilters,
  MartKpis,
  Payment,
  Policy,
  Quote,
  SchemaDetail,
  SchemaSummary,
} from './api.service';

type EntityCode = 'uk' | 'de' | 'be';

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule, FormsModule],
  templateUrl: './app.component.html',
  styleUrl: './app.component.css',
})
export class AppComponent implements OnInit, OnDestroy {
  activeTab: 'operations' | 'batch' | 'schemas' | 'mart' | EntityCode = 'operations';

  schemas: SchemaSummary[] = [];
  selectedSchema: SchemaDetail | null = null;
  schemaLoadError = '';

  martFilters: MartFilters = { lobs: ['mixed'], years: ['all'], quarters: ['all'] };
  martLob = 'mixed';
  martYear = 'all';
  martQuarter = 'all';
  martKpis: MartKpis | null = null;
  gwpByLob: GwpByLob[] = [];
  martLoadError = '';
  private martPollHandle: ReturnType<typeof setInterval> | undefined;

  entityFilters: EntityFilters = { years: ['all'], quarters: ['all'] };
  entityYear: Record<EntityCode, string> = { uk: 'all', de: 'all', be: 'all' };
  entityQuarter: Record<EntityCode, string> = { uk: 'all', de: 'all', be: 'all' };
  entityKpis: Record<EntityCode, EntityKpis | null> = { uk: null, de: null, be: null };
  entityLoadError: Record<EntityCode, string> = { uk: '', de: '', be: '' };
  private entityPollHandle: ReturnType<typeof setInterval> | undefined;

  lobs: string[] = [];
  lobFields: LobDetailField = {};
  selectedLob = '';

  customer = { full_name: '', email: '', phone: '', date_of_birth: '' };
  includeBroker = false;
  broker = { full_name: '', email: '' };
  lobDetail: Record<string, string | boolean> = {};

  quoteResultMessage = '';
  quoteSubmitting = false;

  claimForm = { policy_id: '', claim_amount: null as number | null, description: '', incident_date: '' };
  claimResultMessage = '';
  claimSubmitting = false;

  quotes: Quote[] = [];
  policies: Policy[] = [];
  claims: Claim[] = [];
  payments: Payment[] = [];

  selectedCorrelationId: string | null = null;
  events: KafkaEventLog[] = [];

  @ViewChild('lineageSection') lineageSection?: ElementRef<HTMLElement>;

  readonly existingPctOptions = [25, 50, 75, 100];
  readonly lobFilterOptions = ['mixed', 'liability', 'life', 'property'];

  batchForms: Record<'quote' | 'policy' | 'claim', { count: number; existing_pct: number; lob: string }> = {
    quote: { count: 10, existing_pct: 50, lob: 'mixed' },
    policy: { count: 10, existing_pct: 50, lob: 'mixed' },
    claim: { count: 10, existing_pct: 50, lob: 'mixed' },
  };
  batchSubmitting: Record<'quote' | 'policy' | 'claim', boolean> = { quote: false, policy: false, claim: false };
  batchResultMessage: Record<'quote' | 'policy' | 'claim', string> = { quote: '', policy: '', claim: '' };
  batchRuns: BatchRun[] = [];

  private pollHandle: ReturnType<typeof setInterval> | undefined;

  constructor(private api: ApiService) {}

  ngOnInit(): void {
    this.api.getLobs().subscribe((r) => {
      this.lobs = r.lobs;
      if (this.lobs.length) this.onLobChange(this.lobs[0]);
    });
    this.refreshAll();
    this.loadSchemas();
    this.pollHandle = setInterval(() => this.refreshAll(), 3000);
  }

  loadSchemas(): void {
    this.schemaLoadError = '';
    this.api.listSchemas().subscribe({
      next: (s) => (this.schemas = s),
      error: (err) => (this.schemaLoadError = `Could not reach schema registry: ${err?.error?.detail ?? err.message}`),
    });
  }

  selectSchema(subject: string): void {
    this.api.getSchema(subject).subscribe((s) => (this.selectedSchema = s));
  }

  ngOnDestroy(): void {
    if (this.pollHandle) clearInterval(this.pollHandle);
    this.stopMartPolling();
    this.stopEntityPolling();
  }

  setActiveTab(tab: 'operations' | 'batch' | 'schemas' | 'mart' | EntityCode): void {
    this.activeTab = tab;
    this.stopMartPolling();
    this.stopEntityPolling();
    if (tab === 'schemas') {
      this.loadSchemas();
    } else if (tab === 'mart') {
      this.enterMartTab();
    } else if (tab === 'uk' || tab === 'de' || tab === 'be') {
      this.enterEntityTab(tab);
    }
  }

  enterEntityTab(code: EntityCode): void {
    if (this.entityFilters.years.length <= 1) {
      this.api.getEntityFilters(code).subscribe((f) => (this.entityFilters = f));
    }
    this.loadEntityKpis(code);
    this.entityPollHandle = setInterval(() => this.loadEntityKpis(code), 2000);
  }

  stopEntityPolling(): void {
    if (this.entityPollHandle) {
      clearInterval(this.entityPollHandle);
      this.entityPollHandle = undefined;
    }
  }

  loadEntityKpis(code: EntityCode): void {
    this.entityLoadError[code] = '';
    this.api.getEntityKpis(code, this.entityYear[code], this.entityQuarter[code]).subscribe({
      next: (k) => (this.entityKpis[code] = k),
      error: (err) => (this.entityLoadError[code] = `Could not reach entity data: ${err?.error?.detail ?? err.message}`),
    });
  }

  entityMixBarWidth(mix: { label: string; cnt: number }[], cnt: number): number {
    const max = Math.max(...mix.map((m) => m.cnt), 1);
    return Math.round((cnt / max) * 100);
  }

  enterMartTab(): void {
    if (this.martFilters.lobs.length <= 1) {
      this.api.getMartFilters().subscribe((f) => (this.martFilters = f));
    }
    this.loadMartData();
    this.stopMartPolling();
    this.martPollHandle = setInterval(() => this.loadMartData(), 2000);
  }

  stopMartPolling(): void {
    if (this.martPollHandle) {
      clearInterval(this.martPollHandle);
      this.martPollHandle = undefined;
    }
  }

  loadMartData(): void {
    this.martLoadError = '';
    this.api.getMartKpis(this.martLob, this.martYear, this.martQuarter).subscribe({
      next: (k) => (this.martKpis = k),
      error: (err) => (this.martLoadError = `Could not reach data mart: ${err?.error?.detail ?? err.message}`),
    });
    this.api.getGwpByLob(this.martYear, this.martQuarter).subscribe((g) => (this.gwpByLob = g));
  }

  gwpBarWidth(gwp: number): number {
    const max = Math.max(...this.gwpByLob.map((g) => g.gwp), 1);
    return Math.round((gwp / max) * 100);
  }

  refreshAll(): void {
    this.api.listQuotes().subscribe((q) => (this.quotes = q));
    this.api.listPolicies().subscribe((p) => (this.policies = p));
    this.api.listClaims().subscribe((c) => (this.claims = c));
    this.api.listPayments().subscribe((p) => (this.payments = p));
    this.api.listBatchRuns().subscribe((r) => (this.batchRuns = r));
    if (this.selectedCorrelationId) {
      this.api.listEvents(this.selectedCorrelationId).subscribe((e) => (this.events = e));
    } else {
      this.api.listEvents().subscribe((e) => (this.events = e));
    }
  }

  runBatch(entityType: 'quote' | 'policy' | 'claim'): void {
    this.batchSubmitting[entityType] = true;
    this.batchResultMessage[entityType] = '';
    const req = this.batchForms[entityType];
    const call =
      entityType === 'quote'
        ? this.api.batchQuotes(req)
        : entityType === 'policy'
        ? this.api.batchPolicies(req)
        : this.api.batchClaims(req);

    call.subscribe({
      next: (r) => {
        const failedNote = r.failed_count ? `, ${r.failed_count} failed` : '';
        this.batchResultMessage[
          entityType
        ] = `Batch submitted: ${r.submitted_count}/${r.requested_count} published (${r.existing_target_count} existing, ${r.fresh_target_count} fresh)${failedNote}.`;
        this.batchSubmitting[entityType] = false;
        this.refreshAll();
      },
      error: (err) => {
        this.batchResultMessage[entityType] = `Error: ${err?.error?.detail ?? err.message}`;
        this.batchSubmitting[entityType] = false;
      },
    });
  }

  onLobChange(lob: string): void {
    this.selectedLob = lob;
    this.api.getLobSchema(lob).subscribe((r) => {
      this.lobFields = r.fields;
      this.lobDetail = {};
      for (const field of Object.keys(r.fields)) this.lobDetail[field] = '';
    });
  }

  fieldType(field: string): string {
    const t = this.lobFields[field];
    if (t === 'boolean') return 'checkbox';
    if (t === 'number' || t === 'integer') return 'number';
    return 'text';
  }

  submitQuote(): void {
    this.quoteSubmitting = true;
    this.quoteResultMessage = '';
    const detail: Record<string, unknown> = {};
    for (const [field, raw] of Object.entries(this.lobDetail)) {
      const t = this.lobFields[field];
      if (t === 'number') detail[field] = parseFloat(raw as unknown as string) || 0;
      else if (t === 'integer') detail[field] = parseInt(raw as unknown as string, 10) || 0;
      else if (t === 'boolean') detail[field] = Boolean(raw);
      else detail[field] = raw;
    }

    const body: any = {
      lob: this.selectedLob,
      customer: { ...this.customer },
      lob_detail: detail,
    };
    if (this.includeBroker && this.broker.full_name) body.broker = { ...this.broker };

    this.api.createQuote(body).subscribe({
      next: (r) => {
        this.quoteResultMessage = `Quote ${r.quote_id} submitted (status: ${r.status}). It will move through pricing and policy binding in a few seconds.`;
        this.quoteSubmitting = false;
        this.selectedCorrelationId = r.correlation_id;
        this.refreshAll();
      },
      error: (err) => {
        this.quoteResultMessage = `Error: ${err?.error?.detail ?? err.message}`;
        this.quoteSubmitting = false;
      },
    });
  }

  submitClaim(): void {
    this.claimSubmitting = true;
    this.claimResultMessage = '';
    this.api.createClaim(this.claimForm).subscribe({
      next: (r) => {
        this.claimResultMessage = `Claim ${r.claim_id} submitted against policy (status: ${r.status}).`;
        this.claimSubmitting = false;
        this.selectedCorrelationId = r.correlation_id;
        this.refreshAll();
      },
      error: (err) => {
        this.claimResultMessage = `Error: ${err?.error?.detail ?? err.message}`;
        this.claimSubmitting = false;
      },
    });
  }

  showLineage(correlationId: string): void {
    this.selectedCorrelationId = correlationId;
    this.api.listEvents(correlationId).subscribe((e) => (this.events = e));
    this.lineageSection?.nativeElement.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  clearLineageFilter(): void {
    this.selectedCorrelationId = null;
    this.api.listEvents().subscribe((e) => (this.events = e));
  }

  statusClass(status: string): string {
    const s = (status || '').toLowerCase();
    if (['bound', 'approved', 'paid', 'priced'].includes(s)) return 'status-good';
    if (['rejected', 'declined', 'cancelled'].includes(s)) return 'status-bad';
    return 'status-pending';
  }

  batchStatusClass(status: string): string {
    const s = (status || '').toLowerCase();
    if (s === 'submitted') return 'status-good';
    if (s === 'failed') return 'status-bad';
    return 'status-pending';
  }

  trackByQuoteId(_index: number, q: Quote): string {
    return q.quote_id;
  }

  trackByPolicyId(_index: number, p: Policy): string {
    return p.policy_id;
  }

  trackByClaimId(_index: number, c: Claim): string {
    return c.claim_id;
  }

  trackByPaymentId(_index: number, p: Payment): string {
    return p.payment_id;
  }

  trackByEventId(_index: number, e: KafkaEventLog): number {
    return e.id;
  }

  trackByBatchId(_index: number, r: BatchRun): string {
    return r.batch_id;
  }

  trackBySubject(_index: number, s: SchemaSummary): string {
    return s.subject;
  }
}
