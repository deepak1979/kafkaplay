import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';

const BASE = 'http://localhost:8050/api';

export interface LobDetailField {
  [field: string]: 'string' | 'number' | 'integer' | 'boolean';
}

export interface Quote {
  quote_id: string;
  lob: string;
  status: string;
  premium_amount: number | null;
  currency: string;
  requested_at: string;
  priced_at: string | null;
  customer_name: string;
}

export interface Policy {
  policy_id: string;
  policy_number: string;
  lob: string;
  status: string;
  premium_amount: number;
  currency: string;
  effective_date: string;
  expiry_date: string;
  bound_at: string;
  correlation_id: string;
  customer_name: string;
}

export interface Payment {
  payment_id: string;
  claim_id: string;
  policy_id: string;
  lob: string;
  amount: number;
  payment_method: string;
  status: string;
  paid_at: string;
  correlation_id: string;
  claim_number: string;
}

export interface Claim {
  claim_id: string;
  claim_number: string;
  policy_id: string;
  lob: string;
  status: string;
  claim_amount: number;
  approved_amount: number | null;
  description: string | null;
  incident_date: string | null;
  submitted_at: string;
  processed_at: string | null;
  correlation_id: string;
  policy_number: string;
}

export interface KafkaEventLog {
  id: number;
  event_id: string;
  event_type: string;
  event_version: number;
  lob: string;
  correlation_id: string;
  topic: string;
  kafka_partition: number;
  kafka_offset: number;
  schema_id: number | null;
  source_system: string;
  consumer_name: string;
  occurred_at: string;
  consumed_at: string;
  payload: string;
}

export interface BatchRequest {
  count: number;
  existing_pct: number;
  lob: string;
}

export interface BatchResult {
  batch_id: string;
  entity_type: string;
  requested_count: number;
  existing_target_count: number;
  fresh_target_count: number;
  submitted_count: number;
  failed_count: number;
}

export interface EntityFilters {
  years: (string | number)[];
  quarters: (string | number)[];
}

export interface EntityKpis {
  entity_code: string;
  entity_name: string;
  lob: string;
  filters: { year: string; quarter: string };
  quotes: { total: number; bound: number; pending: number; conversion_rate_pct: number | null };
  policies: { bound: number; gwp: number; avg_premium: number | null };
  claims: {
    pending: number;
    approved: number;
    rejected: number;
    rejection_rate_pct: number | null;
    incurred: number;
  };
  payments: { paid_count: number; pending_payment: number; total_paid: number };
  loss_ratio_pct: number | null;
  specific: Record<string, unknown>;
}

export interface MartFilters {
  lobs: string[];
  years: (string | number)[];
  quarters: (string | number)[];
}

export interface MartKpis {
  filters: { lob: string; year: string; quarter: string };
  quotes: { total: number; bound: number; pending: number; conversion_rate_pct: number | null };
  policies: { bound: number; gwp: number; avg_premium: number | null };
  claims: {
    submitted_total: number;
    pending: number;
    approved: number;
    rejected: number;
    rejection_rate_pct: number | null;
    incurred: number;
  };
  payments: { paid_count: number; pending_payment: number; total_paid: number };
  loss_ratio_pct: number | null;
}

export interface GwpByLob {
  lob: string;
  gwp: number;
}

export interface SchemaGovernance {
  business_owner: string;
  technical_owner: string;
  domain: string;
  classification: string;
  pii_fields: string | null;
  dq_rules_applied: string;
  compatibility_mode: string;
  retention_days: number;
  description: string;
}

export interface SchemaSummary {
  subject: string;
  topic: string;
  lob: string;
  event_type: string;
  schema_id: number;
  version: number;
  governance: SchemaGovernance | null;
}

export interface SchemaDetail {
  subject: string;
  version: number;
  schema_id: number;
  schema_type: string;
  schema: unknown;
  governance: SchemaGovernance | null;
}

export interface BatchRun {
  batch_id: string;
  entity_type: string;
  lob_filter: string;
  requested_count: number;
  existing_pct: number;
  existing_target_count: number;
  fresh_target_count: number;
  submitted_count: number;
  failed_count: number;
  status: string;
  notes: string | null;
  started_at: string;
  completed_at: string | null;
  completed_count: number;
}

@Injectable({ providedIn: 'root' })
export class ApiService {
  constructor(private http: HttpClient) {}

  getLobs(): Observable<{ lobs: string[] }> {
    return this.http.get<{ lobs: string[] }>(`${BASE}/lobs`);
  }

  getLobSchema(lob: string): Observable<{ lob: string; fields: LobDetailField }> {
    return this.http.get<{ lob: string; fields: LobDetailField }>(`${BASE}/lob-schema/${lob}`);
  }

  createQuote(body: unknown): Observable<{ quote_id: string; correlation_id: string; status: string }> {
    return this.http.post<{ quote_id: string; correlation_id: string; status: string }>(`${BASE}/quotes`, body);
  }

  createClaim(body: unknown): Observable<{ claim_id: string; correlation_id: string; status: string; lob: string }> {
    return this.http.post<{ claim_id: string; correlation_id: string; status: string; lob: string }>(
      `${BASE}/claims`,
      body
    );
  }

  listQuotes(limit = 50): Observable<Quote[]> {
    return this.http.get<Quote[]>(`${BASE}/quotes?limit=${limit}`);
  }

  listPolicies(limit = 50): Observable<Policy[]> {
    return this.http.get<Policy[]>(`${BASE}/policies?limit=${limit}`);
  }

  listClaims(limit = 50): Observable<Claim[]> {
    return this.http.get<Claim[]>(`${BASE}/claims?limit=${limit}`);
  }

  listPayments(limit = 50): Observable<Payment[]> {
    return this.http.get<Payment[]>(`${BASE}/payments?limit=${limit}`);
  }

  listEvents(correlationId?: string, limit = 100): Observable<KafkaEventLog[]> {
    const q = correlationId ? `?correlation_id=${correlationId}&limit=${limit}` : `?limit=${limit}`;
    return this.http.get<KafkaEventLog[]>(`${BASE}/events${q}`);
  }

  batchQuotes(req: BatchRequest): Observable<BatchResult> {
    return this.http.post<BatchResult>(`${BASE}/batch/quotes`, req);
  }

  batchPolicies(req: BatchRequest): Observable<BatchResult> {
    return this.http.post<BatchResult>(`${BASE}/batch/policies`, req);
  }

  batchClaims(req: BatchRequest): Observable<BatchResult> {
    return this.http.post<BatchResult>(`${BASE}/batch/claims`, req);
  }

  listBatchRuns(limit = 50): Observable<BatchRun[]> {
    return this.http.get<BatchRun[]>(`${BASE}/batch/runs?limit=${limit}`);
  }

  listSchemas(): Observable<SchemaSummary[]> {
    return this.http.get<SchemaSummary[]>(`${BASE}/schemas`);
  }

  getSchema(subject: string): Observable<SchemaDetail> {
    return this.http.get<SchemaDetail>(`${BASE}/schemas/${subject}`);
  }

  getMartFilters(): Observable<MartFilters> {
    return this.http.get<MartFilters>(`${BASE}/mart/filters`);
  }

  getMartKpis(lob: string, year: string, quarter: string): Observable<MartKpis> {
    return this.http.get<MartKpis>(`${BASE}/mart/kpis?lob=${lob}&year=${year}&quarter=${quarter}`);
  }

  getGwpByLob(year: string, quarter: string): Observable<GwpByLob[]> {
    return this.http.get<GwpByLob[]>(`${BASE}/mart/gwp-by-lob?year=${year}&quarter=${quarter}`);
  }

  getEntityFilters(code: string): Observable<EntityFilters> {
    return this.http.get<EntityFilters>(`${BASE}/entities/${code}/filters`);
  }

  getEntityKpis(code: string, year: string, quarter: string): Observable<EntityKpis> {
    return this.http.get<EntityKpis>(`${BASE}/entities/${code}/kpis?year=${year}&quarter=${quarter}`);
  }
}
