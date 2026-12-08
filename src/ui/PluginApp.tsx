import React, { useState, useEffect, useCallback, useMemo, useRef } from 'react'
// react-i18next is provided by the host shell (window.__lyndrix_react_i18next);
// declared external in vite.ui.config.ts so the plugin shares the host's i18n
// instance + active language. Strings come from locales/iac.<locale>.json,
// auto-registered by core and served via the catalog (namespace "iac").
import { useTranslation } from 'react-i18next'
import {
  iacApi,
  type CatalogService,
  type IaCJob,
  type RunnerTask,
  type OrchestratorStats,
  type Assignment,
  type TerraformHost,
  type ServiceHistoryRow,
  type IaCSettings,
  type PipelinePayload,
  type SettingField,
  type PendingPlanResponse,
  type ScheduledJob,
  type MaintenanceItem,
  type MaintenanceWindow,
  type MaintenanceDefault,
} from './lib/api'
import { useJobsSSE } from './lib/hooks'

// ─── Helpers ─────────────────────────────────────────────────────────────────

// QUEUED (plugin ≥ 1.4): accepted by the control plane, waiting for a runner instance to claim it.
const RUNNING_STATES = new Set(['RUNNING', 'PENDING', 'QUEUED'])
const FAIL_STATES = new Set(['FAILED', 'ERROR', 'ABORTED'])
// SCHEDULED (plugin ≥ 1.6): parked by the runner until the service's maintenance window.
const SCHEDULED_STATE = 'SCHEDULED'
// Maintenance colour token (core ≥ 1.11 / ui ≥ 1.8); older shells fall back to the paused colour.
const MAINT_COLOR = 'var(--lx-state-maintenance, var(--lx-state-paused))'

// In-SPA navigation the shell's BrowserRouter picks up — NOT a full page reload.
// A full reload cold-loads the SPA before dynamic plugin routes register and
// bounces to the dashboard / stalls.
function spaNavigate(path: string) {
  window.history.pushState({}, '', path)
  window.dispatchEvent(new PopStateEvent('popstate'))
}

function goBack() {
  const p = window.location.pathname.replace(/\/+$/, '')
  spaNavigate(p.endsWith('/settings') ? p.slice(0, -'/settings'.length) : p)
}

// Categorical "stem" palette → --lx-chart-1..8 (Theming v2 T1). Single source
// of truth shared with the NiceGUI stack's components._STEM_CHART_VAR and
// pipeline_meta's PhaseDef/PipelineTypeDef.color fields — same 8 keys, same
// --lx-chart-N mapping, same order, so the two GUIs never drift apart again.
// "zinc" is not a chart hue — it's the neutral fallback for "other" stems.
const STEM_COLORS: Record<string, string> = {
  violet: 'var(--lx-chart-1)', sky: 'var(--lx-chart-2)', emerald: 'var(--lx-chart-3)', amber: 'var(--lx-chart-4)',
  rose: 'var(--lx-chart-5)', indigo: 'var(--lx-chart-6)', cyan: 'var(--lx-chart-7)', teal: 'var(--lx-chart-8)',
  zinc: 'var(--lx-text-muted)',
}
function stemColor(s?: string): string {
  return STEM_COLORS[s || ''] || 'var(--lx-accent)'
}

function statusColor(status: string): string {
  const s = (status || '').toUpperCase()
  if (s === 'SUCCESS') return 'var(--lx-state-up)'
  if (FAIL_STATES.has(s)) return 'var(--lx-state-down)'
  if (RUNNING_STATES.has(s)) return 'var(--lx-accent)'
  if (s === SCHEDULED_STATE) return MAINT_COLOR
  return 'var(--lx-state-unknown)'
}

function badgeVariant(status: string): string {
  const s = (status || '').toUpperCase()
  if (s === 'SUCCESS') return 'lx-badge--up'
  if (FAIL_STATES.has(s)) return 'lx-badge--down'
  if (RUNNING_STATES.has(s)) return 'lx-badge--accent'
  if (s === SCHEDULED_STATE) return 'lx-badge--maintenance'
  return 'lx-badge--muted'
}

function describeType(t: string): string {
  return (t || 'unknown').replace(/[:_]/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase())
}

// ─── Shared atoms ────────────────────────────────────────────────────────────

function StatusBadge({ status }: { status: string }) {
  const { t } = useTranslation('iac')
  // SCHEDULED: explicit colour so the badge reads right even on a shell without lx-badge--maintenance.
  const maint = (status || '').toUpperCase() === SCHEDULED_STATE
  return (
    <span className={`lx-badge ${badgeVariant(status)}`}
      style={maint ? { color: MAINT_COLOR, borderColor: `color-mix(in srgb, ${MAINT_COLOR} 40%, transparent)` } : undefined}>
      <span className="lx-dot" />
      {status || t('common.unknown', { defaultValue: 'UNKNOWN' })}
    </span>
  )
}

function ProgressBar({ value, color }: { value: number; color?: string }) {
  const c = color ?? 'var(--lx-accent)'
  return (
    <div style={{
      width: '100%', height: 6, borderRadius: 'var(--lx-radius-full)',
      background: 'var(--lx-border-soft)', overflow: 'hidden',
    }}>
      <div style={{
        width: `${Math.max(0, Math.min(100, value))}%`, height: '100%',
        background: c, transition: 'width var(--lx-transition-slow) var(--lx-ease)',
      }} />
    </div>
  )
}

function Card({ children, accent, hover }: { children: React.ReactNode; accent?: string; hover?: boolean }) {
  return (
    <div className={`lx-card${hover ? ' lx-card-hover' : ''}`} style={{
      overflow: 'hidden',
      ...(accent ? { borderTop: `2px solid ${accent}` } : {}),
    }}>
      {children}
    </div>
  )
}

function KpiCard({ label, value, color, sub }: {
  label: string; value: React.ReactNode; color?: string; sub?: string
}) {
  return (
    <Card hover>
      <div style={{ padding: '16px' }}>
        <div className="lx-eyebrow">{label}</div>
        <div style={{ fontSize: '1.5rem', fontWeight: 700, color: color ?? 'var(--lx-text)', lineHeight: 1.15, marginTop: 6 }}>
          {value}
        </div>
        {sub && <div style={{ fontSize: '0.7rem', color: 'var(--lx-text-muted)', marginTop: 5 }}>{sub}</div>}
      </div>
    </Card>
  )
}

function ErrorBox({ msg }: { msg: string }) {
  return (
    <div style={{
      padding: '0.6rem 1rem', borderRadius: 'var(--lx-radius-md)',
      background: 'color-mix(in srgb, var(--lx-state-down) 10%, transparent)',
      border: '1px solid color-mix(in srgb, var(--lx-state-down) 25%, transparent)',
      color: 'var(--lx-state-down)', fontSize: '0.8rem', marginBottom: '1rem',
    }}>{msg}</div>
  )
}

function Button({ label, onClick, variant = 'default', disabled, title, icon }: {
  label: string; onClick: () => void
  variant?: 'default' | 'primary' | 'danger' | 'warn'; disabled?: boolean; title?: string; icon?: string
}) {
  // 'warn' keeps an amber tone via inline override; the rest map to shared variants.
  const cls =
    variant === 'primary' ? 'lx-btn lx-btn--primary lx-btn--sm'
      : variant === 'danger' ? 'lx-btn lx-btn--danger lx-btn--sm'
        : 'lx-btn lx-btn--secondary lx-btn--sm'
  const warnStyle: React.CSSProperties =
    variant === 'warn'
      ? { color: 'var(--lx-warning)', borderColor: 'color-mix(in srgb, var(--lx-warning) 40%, transparent)', background: 'color-mix(in srgb, var(--lx-warning) 10%, transparent)' }
      : {}
  return (
    <button onClick={onClick} disabled={disabled} title={title}
      className={variant === 'warn' ? 'lx-btn lx-btn--secondary lx-btn--sm' : cls} style={warnStyle}>
      {icon && <span className="material-icons" style={{ fontSize: 15 }}>{icon}</span>}
      {label}
    </button>
  )
}

function Modal({ title, onClose, children, width = 720 }: {
  title: string; onClose: () => void; children: React.ReactNode; width?: number
}) {
  return (
    <div onClick={onClose} className="iac-modal-overlay" style={{
      position: 'fixed', inset: 0, background: 'var(--lx-scrim)', zIndex: 1000,
      display: 'flex', alignItems: 'center', justifyContent: 'center', padding: '2rem',
    }}>
      <div onClick={(e) => e.stopPropagation()} style={{
        width: '100%', maxWidth: width, maxHeight: '85vh', display: 'flex', flexDirection: 'column',
        background: 'var(--lx-elevated-glass, var(--lx-elevated))', border: '1px solid var(--lx-border)',
        borderRadius: 'var(--lx-radius-lg)', overflow: 'hidden',
      }}>
        <div className="lx-card" style={{
          display: 'flex', alignItems: 'center', gap: '0.75rem', padding: '0.75rem 1rem',
          borderBottom: '1px solid var(--lx-border-soft)',
        }}>
          <span style={{ fontWeight: 700, color: 'var(--lx-text)' }}>{title}</span>
          <button onClick={onClose} style={{ marginLeft: 'auto', background: 'none', border: 'none', color: 'var(--lx-text-muted)', cursor: 'pointer', fontSize: '1.1rem' }}>✕</button>
        </div>
        <div style={{ overflow: 'auto', padding: '1rem' }}>{children}</div>
      </div>
    </div>
  )
}

// ─── Confirm dialog (shared, mandatory for every destructive action) ─────────

interface ConfirmOpts {
  title: string
  body: string
  confirmLabel?: string
  onConfirm: () => void
}

function ConfirmDialog({ opts, onClose }: { opts: ConfirmOpts; onClose: () => void }) {
  const { t } = useTranslation('iac')
  return (
    <div onClick={onClose} className="iac-modal-overlay iac-confirm-overlay" style={{
      position: 'fixed', inset: 0, background: 'var(--lx-scrim)', zIndex: 1100,
      display: 'flex', alignItems: 'center', justifyContent: 'center', padding: '2rem',
    }}>
      <div onClick={(e) => e.stopPropagation()} style={{
        width: '100%', maxWidth: 460,
        background: 'var(--lx-elevated-glass, var(--lx-elevated))', border: '1px solid color-mix(in srgb, var(--lx-state-down) 40%, transparent)',
        borderRadius: 'var(--lx-radius-lg)', padding: '1.25rem',
      }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 8 }}>
          <span style={{ fontSize: '1.1rem' }}>⚠️</span>
          <span style={{ fontWeight: 700, color: 'var(--lx-text)', fontSize: '0.95rem' }}>{opts.title}</span>
        </div>
        <div style={{ fontSize: '0.8rem', color: 'var(--lx-text-muted)', lineHeight: 1.5, marginBottom: '1.1rem' }}>
          {opts.body}
        </div>
        <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
          <Button label={t('common.cancel', { defaultValue: 'Cancel' })} onClick={onClose} />
          <Button
            label={opts.confirmLabel ?? t('common.confirm', { defaultValue: 'Confirm' })}
            variant="danger"
            onClick={() => { opts.onConfirm(); onClose() }}
          />
        </div>
      </div>
    </div>
  )
}

type ConfirmFn = (opts: ConfirmOpts) => void
type ToastFn = (msg: string, kind?: 'ok' | 'err') => void

// ─── Live log viewer ─────────────────────────────────────────────────────────

function LogViewer({ jobId, onClose }: { jobId: number; onClose: () => void }) {
  const { t } = useTranslation('iac')
  const [lines, setLines] = useState<string[]>([])
  const [grep, setGrep] = useState('')
  const [err, setErr] = useState<string | null>(null)
  const scrollRef = useRef<HTMLDivElement | null>(null)

  const inFlight = useRef(false)

  const load = useCallback(async () => {
    if (inFlight.current) return
    inFlight.current = true
    try {
      const res = await iacApi.jobLogs(jobId, 600, grep || undefined)
      setLines(res.lines)
      setErr(null)
    } catch (e) {
      setErr(e instanceof Error ? e.message : t('log.loadError', { defaultValue: 'Log konnte nicht geladen werden' }))
    } finally {
      inFlight.current = false
    }
  }, [jobId, grep])

  // Self-scheduling poll: re-arm only after the previous load settles, skip
  // while the tab is hidden, and never let overlapping loads stack up (the
  // in-flight guard above + the apiFetch timeout bound each request).
  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout> | null = null

    const tick = async () => {
      if (stopped) return
      if (!document.hidden) await load()
      if (stopped) return
      timer = setTimeout(() => void tick(), 2000)
    }

    void tick()
    return () => {
      stopped = true
      if (timer) clearTimeout(timer)
    }
  }, [load])

  useEffect(() => {
    if (scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight
  }, [lines])

  return (
    <div onClick={onClose} className="iac-modal-overlay" style={{
      position: 'fixed', inset: 0, background: 'var(--lx-scrim)', zIndex: 1000,
      display: 'flex', alignItems: 'center', justifyContent: 'center', padding: '2rem',
    }}>
      <div onClick={(e) => e.stopPropagation()} style={{
        width: '100%', maxWidth: 1000, height: '80vh', display: 'flex', flexDirection: 'column',
        background: 'var(--lx-elevated-glass, var(--lx-elevated))', border: '1px solid var(--lx-border)',
        borderRadius: 'var(--lx-radius-lg)', overflow: 'hidden',
      }}>
        <div className="lx-card" style={{
          display: 'flex', alignItems: 'center', gap: '0.75rem', padding: '0.75rem 1rem', flexWrap: 'wrap',
          borderBottom: '1px solid var(--lx-border-soft)',
        }}>
          <span style={{ fontWeight: 700, color: 'var(--lx-accent)' }}>{t('log.title', { defaultValue: 'Live Logs · Job #{{id}}', id: jobId })}</span>
          <input className="lx-input lx-mono iac-search" value={grep} onChange={(e) => setGrep(e.target.value)} placeholder={t('log.grepPlaceholder', { defaultValue: 'grep…' })} style={{ marginLeft: 'auto', width: 200 }} />
          <button onClick={onClose} style={{ background: 'none', border: 'none', color: 'var(--lx-text-muted)', cursor: 'pointer', fontSize: '1.1rem' }}>✕</button>
        </div>
        <div ref={scrollRef} className="lx-terminal" style={{ flex: 1 }}>
          {err ? <span style={{ color: 'var(--lx-state-down)' }}>{err}</span>
            : lines.length ? lines.join('\n') : t('log.empty', { defaultValue: 'Keine Logs gefunden.' })}
        </div>
      </div>
    </div>
  )
}

// ─── Active pipelines (live) ─────────────────────────────────────────────────

function ActivePipelines({ jobs, runnersByJob, onLogs, scheduled = 0, onMaintenance }: {
  jobs: IaCJob[]
  runnersByJob: Record<number, [string, RunnerTask][]>
  onLogs: (id: number) => void
  scheduled?: number
  onMaintenance?: () => void
}) {
  const { t } = useTranslation('iac')
  const running = jobs.filter((j) => RUNNING_STATES.has((j.status || '').toUpperCase()))
  // Parked deploys are shown separately ("scheduled: n") — they are not executing.
  const scheduledNote = scheduled > 0 ? (
    <div className="lx-card" style={{
      display: 'flex', alignItems: 'center', gap: 8, padding: '0.6rem 1rem', marginBottom: '1rem',
      borderLeft: `3px solid ${MAINT_COLOR}`,
    }}>
      <span className="material-icons" style={{ fontSize: 16, color: MAINT_COLOR }}>schedule</span>
      <span style={{ fontSize: '0.78rem', color: 'var(--lx-text)' }}>
        {t('active.scheduled', { defaultValue: '{{count}} deployment(s) scheduled for a maintenance window', count: scheduled })}
      </span>
      {onMaintenance && (
        <div style={{ marginLeft: 'auto' }}>
          <Button label={t('active.openMaintenance', { defaultValue: 'Maintenance' })} icon="event_available" onClick={onMaintenance} />
        </div>
      )}
    </div>
  ) : null
  if (!running.length) {
    return (
      <div>
        {scheduledNote}
        <div className="lx-card lx-empty">
          <span className="material-icons">task_alt</span>
          <div style={{ fontWeight: 600, color: 'var(--lx-text)' }}>{t('active.stableTitle', { defaultValue: 'Infrastructure is stable' })}</div>
          <div style={{ fontSize: '0.8rem' }}>{t('active.stableBody', { defaultValue: 'No active jobs running right now.' })}</div>
        </div>
      </div>
    )
  }
  return (
    <div>
    {scheduledNote}
    <div className="iac-card-grid" style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))', gap: '1rem' }}>
      {running.map((job) => {
        const runners = runnersByJob[job.id] || []
        return (
          <Card key={job.id} accent="var(--lx-accent)">
            <div style={{ padding: '1rem' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start' }}>
                <div>
                  <div style={{ fontWeight: 800, color: 'var(--lx-accent)', fontSize: '1.05rem' }}>{t('active.pipeline', { defaultValue: 'Pipeline #{{id}}', id: job.id })}</div>
                  <div style={{ fontSize: '0.6rem', textTransform: 'uppercase', letterSpacing: '0.1em', color: 'var(--lx-text-muted)', fontWeight: 700 }}>{job.pipeline_type}</div>
                </div>
                <StatusBadge status={job.status} />
              </div>
              <div style={{ marginTop: '0.85rem', display: 'flex', alignItems: 'center', gap: 8 }}>
                <div style={{ flex: 1 }}><ProgressBar value={job.progress} /></div>
                <span style={{ fontSize: '0.7rem', fontWeight: 700, color: 'var(--lx-text)' }}>{job.progress}%</span>
              </div>
              <div style={{ marginTop: 6, fontSize: '0.7rem', fontFamily: 'var(--lx-font-mono)', color: 'var(--lx-text-muted)', whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                {job.current_step || '…'}
              </div>

              <div style={{ fontSize: '0.6rem', textTransform: 'uppercase', letterSpacing: '0.08em', color: 'var(--lx-text-muted)', fontWeight: 700, marginTop: '0.9rem', marginBottom: 4 }}>{t('active.activeRunners', { defaultValue: 'Active Runners' })}</div>
              <div style={{ background: 'rgba(0,0,0,0.25)', border: '1px solid var(--lx-border-soft)', borderRadius: 'var(--lx-radius-sm)', padding: '0.4rem 0.6rem', minHeight: 28 }}>
                {runners.length ? runners.map(([name, data]) => (
                  <div key={name} style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: '0.68rem', color: 'var(--lx-text)' }}>
                    <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{name}</span>
                    <span style={{ marginLeft: 'auto', fontSize: '0.6rem', color: 'var(--lx-text-muted)' }}>{String(data.status ?? '')}</span>
                  </div>
                )) : <span style={{ fontSize: '0.65rem', color: 'var(--lx-text-muted)', fontStyle: 'italic' }}>{t('active.waitingPool', { defaultValue: 'Waiting for pool…' })}</span>}
              </div>

              <div style={{ marginTop: '0.85rem' }}>
                <Button label={t('active.liveLogs', { defaultValue: 'Live Logs' })} onClick={() => onLogs(job.id)} />
              </div>
            </div>
          </Card>
        )
      })}
    </div>
    </div>
  )
}

// ─── History ─────────────────────────────────────────────────────────────────

function History({ jobs, onLogs }: { jobs: IaCJob[]; onLogs: (id: number) => void }) {
  const { t } = useTranslation('iac')
  const [filter, setFilter] = useState('')
  const term = filter.toLowerCase()
  const rows = term
    ? jobs.filter((j) => String(j.id).includes(term) || j.pipeline_type.toLowerCase().includes(term) || j.status.toLowerCase().includes(term))
    : jobs

  return (
    <div>
      <div className="iac-view-header iac-hist-header" style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1rem', gap: 8 }}>
        <h2 style={{ margin: 0, fontSize: '1rem', fontWeight: 700, color: 'var(--lx-text)' }}>{t('history.title', { defaultValue: 'Deployment History' })}</h2>
        <input className="lx-input iac-search" value={filter} onChange={(e) => setFilter(e.target.value)} placeholder={t('history.filterPlaceholder', { defaultValue: 'Filter ID / Type / Status…' })} style={{ width: 240 }} />
      </div>
      <Card>
        {rows.length === 0 && (
          <div style={{ padding: '2rem', textAlign: 'center', color: 'var(--lx-text-muted)', fontSize: '0.85rem' }}>{t('history.empty', { defaultValue: 'Keine Deployments gefunden.' })}</div>
        )}
        {rows.map((job, i) => (
          <div key={job.id} className="iac-hist-row" style={{
            display: 'flex', alignItems: 'center', gap: '0.75rem', padding: '0.6rem 1rem',
            borderTop: i === 0 ? 'none' : '1px solid var(--lx-border-soft)',
          }}>
            <span style={{ width: 4, height: 30, borderRadius: 'var(--lx-radius-sm)', background: statusColor(job.status), flexShrink: 0 }} />
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--lx-text)' }}>
                #{job.id} · {describeType(job.pipeline_type)}
              </div>
              <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)' }}>
                {job.start_time} → {job.end_time}
              </div>
            </div>
            <div className="iac-hist-progress" style={{ width: 90 }}><ProgressBar value={job.progress} color={statusColor(job.status)} /></div>
            <StatusBadge status={job.status} />
            <button onClick={() => onLogs(job.id)} title={t('history.logs', { defaultValue: 'Logs' })} style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--lx-accent)', fontSize: '0.72rem', fontWeight: 600 }}>
              {t('history.logs', { defaultValue: 'Logs' })}
            </button>
          </div>
        ))}
      </Card>
    </div>
  )
}

// ─── Service history modal ───────────────────────────────────────────────────

function ServiceHistoryModal({ service, onClose, onLogs }: {
  service: string; onClose: () => void; onLogs: (id: number) => void
}) {
  const { t } = useTranslation('iac')
  const [rows, setRows] = useState<ServiceHistoryRow[] | null>(null)
  const [err, setErr] = useState<string | null>(null)

  useEffect(() => {
    iacApi.serviceHistory(service)
      .then(setRows)
      .catch((e) => setErr(e instanceof Error ? e.message : t('serviceHistory.loadError', { defaultValue: 'Verlauf konnte nicht geladen werden' })))
  }, [service])

  return (
    <Modal title={t('serviceHistory.title', { defaultValue: 'Deployment History: {{service}}', service })} onClose={onClose}>
      {err && <ErrorBox msg={err} />}
      {!rows && !err && <div style={{ color: 'var(--lx-text-muted)' }}>{t('serviceHistory.loading', { defaultValue: 'Lade…' })}</div>}
      {rows && rows.length === 0 && (
        <div style={{ color: 'var(--lx-text-muted)', fontStyle: 'italic' }}>{t('serviceHistory.empty', { defaultValue: 'Keine Einträge gefunden.' })}</div>
      )}
      {rows && rows.map((r, i) => (
        <div key={r.id} className="iac-hist-row" style={{
          display: 'flex', alignItems: 'center', gap: 12, padding: '0.5rem 0',
          borderTop: i === 0 ? 'none' : '1px solid var(--lx-border-soft)',
        }}>
          <span style={{ fontFamily: 'var(--lx-font-mono)', fontSize: '0.72rem', color: 'var(--lx-text-muted)', width: 50 }}>#{r.id}</span>
          <span style={{ flex: 1, fontSize: '0.72rem', color: 'var(--lx-text)' }}>{r.start_time}</span>
          <StatusBadge status={r.status} />
          <button onClick={() => { onClose(); onLogs(r.id) }} style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--lx-accent)', fontSize: '0.72rem', fontWeight: 600 }}>{t('history.logs', { defaultValue: 'Logs' })}</button>
        </div>
      ))}
    </Modal>
  )
}

// ─── Service catalog ─────────────────────────────────────────────────────────

function ServiceCatalog({ confirm, toast, onLogs }: { confirm: ConfirmFn; toast: ToastFn; onLogs: (id: number) => void }) {
  const { t } = useTranslation('iac')
  const [services, setServices] = useState<CatalogService[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [search, setSearch] = useState('')
  const [historyFor, setHistoryFor] = useState<string | null>(null)

  useEffect(() => {
    iacApi.catalog()
      .then(setServices)
      .catch((e) => setError(e instanceof Error ? e.message : t('catalog.loadError', { defaultValue: 'Katalog konnte nicht geladen werden' })))
      .finally(() => setLoading(false))
  }, [])

  function deploy(name: string, branch?: string) {
    confirm({
      title: t('catalog.deployConfirmTitle', { defaultValue: 'Deploy service "{{name}}"?', name }),
      body: t('catalog.deployConfirmBody', { defaultValue: 'This triggers a single-service deployment of "{{name}}" on branch {{branch}}. Real services will be updated.', name, branch: branch || 'main' }),
      confirmLabel: t('catalog.deployConfirmLabel', { defaultValue: 'Deploy' }),
      onConfirm: () => {
        // No optimistic "queued" toast: the backend emits a `deployment_started`
        // notification (with the live job number) that is the single source of
        // truth. Toasting here as well produced a duplicate "pipeline start"
        // notice, and falsely claimed success when the engine's dispatch lock
        // rejected the run as already-running.
        iacApi.deployService(name, branch || 'main')
          .catch((e) => toast(e instanceof Error ? e.message : t('catalog.deployError', { defaultValue: 'Deploy fehlgeschlagen' }), 'err'))
      },
    })
  }

  const term = search.toLowerCase()
  const rows = services.filter((s) => !term || (s.name || '').toLowerCase().includes(term) || (s.repository_name || '').toLowerCase().includes(term))

  return (
    <div>
      <div className="iac-view-header" style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1rem', gap: 8 }}>
        <h2 style={{ margin: 0, fontSize: '1rem', fontWeight: 700, color: 'var(--lx-text)' }}>{t('catalog.title', { defaultValue: 'Service Catalog' })}</h2>
        <input className="lx-input iac-search" value={search} onChange={(e) => setSearch(e.target.value)} placeholder={t('catalog.searchPlaceholder', { defaultValue: 'Service suchen…' })} style={{ width: 240 }} />
      </div>
      {error && <ErrorBox msg={error} />}
      {loading && <div style={{ color: 'var(--lx-text-muted)', padding: '2rem', textAlign: 'center' }}>{t('catalog.loading', { defaultValue: 'Lade Katalog…' })}</div>}
      {!loading && rows.length === 0 && (
        <Card><div style={{ padding: '2rem', textAlign: 'center', color: 'var(--lx-text-muted)', fontSize: '0.85rem' }}>{t('catalog.empty', { defaultValue: 'Keine Services gefunden. Stelle sicher, dass "iac_controller" synchronisiert ist.' })}</div></Card>
      )}
      <div className="iac-card-grid" style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))', gap: '1rem' }}>
        {rows.map((svc) => {
          const name = svc.name || t('catalog.unknownService', { defaultValue: 'Unknown' })
          const branch = svc.branch || 'main'
          const target = svc.target_environment || svc.host || t('catalog.autoAssigned', { defaultValue: 'Auto-Assigned' })
          return (
            <Card key={name} accent="var(--lx-accent-2)">
              <div style={{ padding: '1rem' }}>
                <div style={{ fontWeight: 700, color: 'var(--lx-text)', fontSize: '0.9rem' }}>{name}</div>
                <div style={{ fontSize: '0.65rem', color: 'var(--lx-text-muted)' }}>{t('catalog.repo', { defaultValue: 'Repo: {{name}}', name: svc.repository_name || name })}</div>
                <div style={{ display: 'flex', gap: '1rem', marginTop: '0.7rem', fontSize: '0.68rem', color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)' }}>
                  <span>{target}</span>
                  <span>{branch}</span>
                </div>
                <div style={{ marginTop: '0.85rem', display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <Button label={t('catalog.history', { defaultValue: 'History' })} onClick={() => setHistoryFor(name)} />
                  <Button label={t('catalog.deploy', { defaultValue: 'Deploy' })} variant="primary" onClick={() => deploy(name, branch)} />
                </div>
              </div>
            </Card>
          )
        })}
      </div>
      {historyFor && <ServiceHistoryModal service={historyFor} onClose={() => setHistoryFor(null)} onLogs={onLogs} />}
    </div>
  )
}

// ─── Maintenance windows (plugin 1.6) ────────────────────────────────────────

function fmtTs(iso: string | null | undefined): string {
  if (!iso) return '—'
  const d = new Date(iso)
  return isNaN(d.getTime()) ? String(iso) : d.toLocaleString()
}

function describeWindow(w: MaintenanceWindow): string {
  if (w.type === 'weekly') return `${(w.days || []).join(',')} ${w.start}–${w.end}${w.tz ? ` ${w.tz}` : ''}`
  if (w.type === 'once') return `${fmtTs(w.start)} → ${fmtTs(w.end)}${w.note ? ` · ${w.note}` : ''}`
  return `cron ${w.expr} +${w.duration_minutes} min${w.tz ? ` ${w.tz}` : ''}`
}

function MaintStateBadge({ item }: { item: MaintenanceItem }) {
  const { t } = useTranslation('iac')
  const st = item.state
  if (st?.active) {
    const label = st.source === 'override'
      ? t('maintenance.overrideUntil', { defaultValue: 'override until {{until}}', until: fmtTs(st.until) })
      : t('maintenance.activeUntil', { defaultValue: 'active until {{until}}', until: fmtTs(st.until) })
    return (
      <span className="lx-badge lx-badge--maintenance" style={{ color: MAINT_COLOR, borderColor: `color-mix(in srgb, ${MAINT_COLOR} 40%, transparent)` }}>
        <span className="lx-dot" />{label}
      </span>
    )
  }
  if (st?.next_start) {
    return <span className="lx-badge lx-badge--muted">{t('maintenance.nextStart', { defaultValue: 'next {{at}}', at: fmtTs(st.next_start) })}</span>
  }
  return <span className="lx-badge lx-badge--muted">{t('maintenance.noWindow', { defaultValue: 'no window' })}</span>
}

function Maintenance({ confirm, toast, statsTick, onLogs }: {
  confirm: ConfirmFn; toast: ToastFn; statsTick: number; onLogs: (id: number) => void
}) {
  const { t } = useTranslation('iac')
  const [schedules, setSchedules] = useState<ScheduledJob[] | null>(null)
  const [items, setItems] = useState<MaintenanceItem[] | null>(null)
  const [meta, setMeta] = useState<{ sites: string[]; stages: string[]; kinds: string[]; published_at: string | null }>({ sites: [], stages: [], kinds: [], published_at: null })
  const [defaults, setDefaults] = useState<MaintenanceDefault[] | null>(null)
  const [hint, setHint] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [site, setSite] = useState('')
  const [stage, setStage] = useState('')
  const [kind, setKind] = useState('')
  const [q, setQ] = useState('')
  const [tick, setTick] = useState(0)

  useEffect(() => {
    let cancelled = false
    iacApi.listSchedules()
      .then((r) => { if (!cancelled) setSchedules(r.schedules) })
      .catch((e) => { if (!cancelled) setError(e instanceof Error ? e.message : t('maintenance.loadError', { defaultValue: 'Could not load maintenance data.' })) })
    iacApi.maintenanceDefault()
      .then((r) => { if (!cancelled) { setDefaults(r.defaults); setHint(r.hint) } })
      .catch(() => { /* card shows the empty state */ })
    return () => { cancelled = true }
  }, [statsTick, tick])

  useEffect(() => {
    let cancelled = false
    iacApi.maintenanceWindows({ site, stage, kind, q })
      .then((r) => { if (!cancelled) { setItems(r.items); setMeta({ sites: r.sites, stages: r.stages, kinds: r.kinds, published_at: r.published_at }); setError(null) } })
      .catch((e) => { if (!cancelled) setError(e instanceof Error ? e.message : t('maintenance.loadError', { defaultValue: 'Could not load maintenance data.' })) })
    return () => { cancelled = true }
  }, [statsTick, tick, site, stage, kind, q])

  function runNow(job: ScheduledJob) {
    confirm({
      title: t('maintenance.runNowConfirmTitle', { defaultValue: 'Run deployment #{{id}} now?', id: job.id }),
      body: t('maintenance.runNowConfirmBody', { defaultValue: 'Deploys "{{service}}" ({{branch}}) outside its maintenance window. The deploy announces a maintenance override for the affected service and host, so monitoring shows "maintenance" instead of "down".', service: job.service || '?', branch: job.branch || 'main' }),
      confirmLabel: t('maintenance.runNowLabel', { defaultValue: 'Run now' }),
      onConfirm: () => {
        iacApi.runNow(job.id)
          .then(() => { toast(t('maintenance.runNowQueued', { defaultValue: 'Deployment #{{id}} queued to run now.', id: job.id })); setTick((n) => n + 1) })
          .catch((e) => toast(e instanceof Error ? e.message : t('maintenance.runNowError', { defaultValue: 'Run now failed.' }), 'err'))
      },
    })
  }

  function cancel(job: ScheduledJob) {
    confirm({
      title: t('maintenance.cancelConfirmTitle', { defaultValue: 'Cancel scheduled deployment #{{id}}?', id: job.id }),
      body: t('maintenance.cancelConfirmBody', { defaultValue: 'The parked deployment of "{{service}}" is aborted. The next CI trigger schedules it again.', service: job.service || '?' }),
      confirmLabel: t('maintenance.cancelLabel', { defaultValue: 'Cancel deployment' }),
      onConfirm: () => {
        iacApi.cancelSchedule(job.id)
          .then(() => { toast(t('maintenance.cancelled', { defaultValue: 'Scheduled deployment #{{id}} cancelled.', id: job.id })); setTick((n) => n + 1) })
          .catch((e) => toast(e instanceof Error ? e.message : t('maintenance.cancelError', { defaultValue: 'Cancel failed.' }), 'err'))
      },
    })
  }

  const kindLabel = (k: string) => t(`maintenance.kind.${k}`, { defaultValue: k })
  const inheritedLabel = (v: MaintenanceItem['inherited_from']) =>
    v === 'host' ? t('maintenance.inheritedHost', { defaultValue: 'from host' })
      : v === 'host+own' ? t('maintenance.inheritedHostOwn', { defaultValue: 'own + from host' })
      : v === 'stage_default' ? t('maintenance.inheritedStage', { defaultValue: 'stage default' })
        : v === 'site_default' ? t('maintenance.inheritedSite', { defaultValue: 'site default' })
          : t('maintenance.own', { defaultValue: 'own' })
  const headerCell: React.CSSProperties = { fontSize: '0.6rem', textTransform: 'uppercase', letterSpacing: '0.08em', color: 'var(--lx-text-muted)', fontWeight: 700 }

  return (
    <div>
      {error && <ErrorBox msg={error} />}

      {/* 1 — Scheduled deployments */}
      <SectionCard title={t('maintenance.scheduledTitle', { defaultValue: 'Scheduled deployments' })}>
        {schedules === null && <div style={{ color: 'var(--lx-text-muted)' }}>{t('serviceHistory.loading', { defaultValue: 'Loading…' })}</div>}
        {schedules && schedules.length === 0 && (
          <div style={{ color: 'var(--lx-text-muted)', fontStyle: 'italic', fontSize: '0.8rem' }}>{t('maintenance.scheduledEmpty', { defaultValue: 'No deployment is waiting for a maintenance window.' })}</div>
        )}
        {schedules && schedules.map((job, i) => (
          <div key={job.id} className="iac-hist-row" style={{
            display: 'flex', alignItems: 'center', gap: '0.75rem', padding: '0.6rem 0',
            borderTop: i === 0 ? 'none' : '1px solid var(--lx-border-soft)',
          }}>
            <span style={{ width: 4, height: 34, borderRadius: 'var(--lx-radius-sm)', background: MAINT_COLOR, flexShrink: 0 }} />
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--lx-text)' }}>
                #{job.id} · {job.service || describeType(job.pipeline_type)} <span style={{ color: 'var(--lx-text-muted)', fontWeight: 400 }}>({job.branch || 'main'} · {job.trigger})</span>
              </div>
              <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)' }}>
                {t('maintenance.notBefore', { defaultValue: 'not before' })} {fmtTs(job.not_before)}
                {job.schedule_reason ? ` · ${job.schedule_reason}` : ''}
              </div>
            </div>
            <StatusBadge status="SCHEDULED" />
            <Button label={t('history.logs', { defaultValue: 'Logs' })} onClick={() => onLogs(job.id)} />
            <Button label={t('maintenance.runNow', { defaultValue: 'Run now' })} icon="play_arrow" variant="warn" onClick={() => runNow(job)} />
            <Button label={t('maintenance.cancel', { defaultValue: 'Cancel' })} icon="close" variant="danger" onClick={() => cancel(job)} />
          </div>
        ))}
      </SectionCard>

      {/* 2 — Effective windows */}
      <SectionCard title={t('maintenance.windowsTitle', { defaultValue: 'Effective maintenance windows' })}>
        <div className="iac-view-header" style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: '0.75rem' }}>
          <select className="lx-input" value={site} onChange={(e) => setSite(e.target.value)} style={{ width: 150 }}>
            <option value="">{t('maintenance.allSites', { defaultValue: 'All sites' })}</option>
            {meta.sites.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
          <select className="lx-input" value={stage} onChange={(e) => setStage(e.target.value)} style={{ width: 150 }}>
            <option value="">{t('maintenance.allStages', { defaultValue: 'All stages' })}</option>
            {meta.stages.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
          <select className="lx-input" value={kind} onChange={(e) => setKind(e.target.value)} style={{ width: 150 }}>
            <option value="">{t('maintenance.allKinds', { defaultValue: 'All kinds' })}</option>
            {meta.kinds.map((k) => <option key={k} value={k}>{kindLabel(k)}</option>)}
          </select>
          <input className="lx-input iac-search" value={q} onChange={(e) => setQ(e.target.value)} placeholder={t('maintenance.searchPlaceholder', { defaultValue: 'Name / host…' })} style={{ flex: 1, minWidth: 160 }} />
        </div>
        {items === null && <div style={{ color: 'var(--lx-text-muted)' }}>{t('serviceHistory.loading', { defaultValue: 'Loading…' })}</div>}
        {items && items.length === 0 && (
          <div style={{ color: 'var(--lx-text-muted)', fontStyle: 'italic', fontSize: '0.8rem' }}>
            {t('maintenance.windowsEmpty', { defaultValue: 'No windows published yet — the runner publishes them after the next inventory generation.' })}
          </div>
        )}
        {items && items.map((it, i) => (
          <div key={`${it.kind}:${it.site}:${it.stage}:${it.name}`} className="iac-hist-row" style={{
            display: 'flex', alignItems: 'center', gap: '0.75rem', padding: '0.5rem 0',
            borderTop: i === 0 ? 'none' : '1px solid var(--lx-border-soft)',
          }}>
            <span className="lx-badge lx-badge--muted" style={{ minWidth: 86, justifyContent: 'center' }}>{kindLabel(it.kind)}</span>
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--lx-text)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                {it.name}
                <span style={{ color: 'var(--lx-text-muted)', fontWeight: 400, fontSize: '0.68rem', marginLeft: 6 }}>{[it.site, it.stage].filter(Boolean).join('/')}</span>
                {!it.ci_id && <span title={t('maintenance.noCi', { defaultValue: 'no CI id (Entity Registry) — not published on the bus' })} style={{ color: 'var(--lx-warning)', marginLeft: 6, fontSize: '0.66rem' }}>⚠</span>}
              </div>
              <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                {it.windows.length ? it.windows.map(describeWindow).join(' · ') : t('maintenance.noWindow', { defaultValue: 'no window' })}
                {' '}<span style={{ fontFamily: 'inherit' }}>({inheritedLabel(it.inherited_from)})</span>
                {it.deploy_policy && <span> · {t(`maintenance.policy.${it.deploy_policy}`, { defaultValue: it.deploy_policy })}</span>}
              </div>
            </div>
            <MaintStateBadge item={it} />
          </div>
        ))}
        {meta.published_at && (
          <div style={{ marginTop: 8, fontSize: '0.62rem', color: 'var(--lx-text-muted)' }}>
            {t('maintenance.publishedAt', { defaultValue: 'published {{at}}', at: fmtTs(meta.published_at) })}
          </div>
        )}
      </SectionCard>

      {/* 3 — Default windows: read-only (decision C: edited in the iac-controller repo) */}
      <SectionCard title={t('maintenance.defaultTitle', { defaultValue: 'Default windows (maintenance_default)' })}>
        <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8, fontSize: '0.74rem', color: 'var(--lx-text-muted)', marginBottom: '0.75rem' }}>
          <span className="material-icons" style={{ fontSize: 16, color: 'var(--lx-accent)' }}>lock</span>
          <span>{t('maintenance.readOnlyHint', { defaultValue: 'Read-only. The switch is changed in the iac-controller repository (file stage_vars.yml / site_vars.yml, block maintenance_default → enabled). The next sync republishes it.' })}{hint ? '' : ''}</span>
        </div>
        {defaults === null && <div style={{ color: 'var(--lx-text-muted)' }}>{t('serviceHistory.loading', { defaultValue: 'Loading…' })}</div>}
        {defaults && defaults.length === 0 && (
          <div style={{ color: 'var(--lx-text-muted)', fontStyle: 'italic', fontSize: '0.8rem' }}>{t('maintenance.defaultEmpty', { defaultValue: 'No snapshot yet.' })}</div>
        )}
        <div style={{ display: 'grid', gap: 4 }}>
          {defaults && defaults.map((d) => (
            <div key={`${d.site}/${d.stage}`} style={{ display: 'flex', alignItems: 'center', gap: 10, fontSize: '0.74rem', flexWrap: 'wrap', padding: '0.3rem 0', borderTop: '1px solid var(--lx-border-soft)' }}>
              <span style={{ fontFamily: 'var(--lx-font-mono)', fontWeight: 700, color: 'var(--lx-text)', minWidth: 140 }}>{d.site}/{d.stage}</span>
              <span className={`lx-badge ${d.enabled ? 'lx-badge--up' : 'lx-badge--muted'}`}>
                <span className="lx-dot" />{d.enabled ? t('maintenance.enabled', { defaultValue: 'on' }) : t('maintenance.disabled', { defaultValue: 'off' })}
              </span>
              <span style={{ color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)', fontSize: '0.66rem', flex: 1, minWidth: 160 }}>
                {d.level === null
                  ? t('maintenance.noDefault', { defaultValue: 'no maintenance_default defined' })
                  : (d.windows.length ? d.windows.map(describeWindow).join(' · ') : t('maintenance.noWindow', { defaultValue: 'no window' }))}
                {d.level === 'site' && <span> · {t('maintenance.levelSite', { defaultValue: 'site level' })}</span>}
                {d.errors.length > 0 && <span style={{ color: 'var(--lx-state-down)' }}> · {d.errors.join('; ')}</span>}
              </span>
              <span title={d.source_file} style={{ fontSize: '0.62rem', color: 'var(--lx-text-muted)', fontFamily: 'var(--lx-font-mono)', overflow: 'hidden', textOverflow: 'ellipsis', maxWidth: 320 }}>{d.source_file}</span>
            </div>
          ))}
        </div>
      </SectionCard>
    </div>
  )
}

// ─── Overview (stats) ────────────────────────────────────────────────────────

function Overview({ statsTick, isRunning, jobs, runningCount, scheduled = 0, onNavigate }: {
  statsTick: number; isRunning: boolean; jobs: IaCJob[]; runningCount: number; scheduled?: number
  onNavigate: (tab: TabId) => void
}) {
  const { t } = useTranslation('iac')
  const [stats, setStats] = useState<OrchestratorStats | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    iacApi.stats()
      .then((s) => { if (!cancelled) { setStats(s); setError(null) } })
      .catch((e) => { if (!cancelled) setError(e instanceof Error ? e.message : t('overview.loadError', { defaultValue: 'Statistik konnte nicht geladen werden' })) })
    return () => { cancelled = true }
  }, [statsTick])

  if (error) return <ErrorBox msg={error} />
  if (!stats) return <div style={{ color: 'var(--lx-text-muted)', padding: '2rem', textAlign: 'center' }}>{t('overview.loading', { defaultValue: 'Lade Statistiken…' })}</div>

  const rateColor = stats.success_rate >= 80 ? 'var(--lx-state-up)' : stats.success_rate >= 50 ? 'var(--lx-warning)' : 'var(--lx-state-down)'
  const lastColor = stats.last_deployment_status === 'SUCCESS' ? 'var(--lx-state-up)'
    : stats.last_deployment_status === 'RUNNING' ? 'var(--lx-warning)'
      : FAIL_STATES.has(stats.last_deployment_status || '') ? 'var(--lx-state-down)' : undefined
  const byStatus = Object.entries(stats.by_status).sort((a, b) => b[1] - a[1])

  const pipelineBadge = runningCount > 0 ? (
    <span style={{ background: 'var(--lx-accent)', color: 'var(--lx-on-accent-text)', borderRadius: 'var(--lx-radius-full)', fontSize: '0.55rem', fontWeight: 800, padding: '1px 5px' }}>{runningCount}</span>
  ) : null
  const activeJob = jobs.find((j) => RUNNING_STATES.has((j.status || '').toUpperCase()))
  const phaseSuccessRate = stats.by_phase.length
    ? Math.round(stats.by_phase.reduce((a, p) => a + (p.total ? p.success_rate : 0), 0) / stats.by_phase.filter((p) => p.total > 0).length || 0)
    : null
  const tileRateColor = stats.success_rate >= 80 ? 'var(--lx-state-up)' : stats.success_rate >= 50 ? 'var(--lx-warning)' : 'var(--lx-state-down)'

  return (
    <div>
      {/* Nav tiles — click to enter a view */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: '0.75rem', marginBottom: '1.75rem' }}>
        <NavTile
          icon="rocket_launch" label={t('overview.navPipelines', { defaultValue: 'Pipelines' })}
          value={runningCount > 0 ? t('overview.running', { defaultValue: '{{count}} running', count: runningCount }) : t('overview.idle', { defaultValue: 'Idle' })}
          sub={activeJob?.current_step ?? (isRunning ? t('overview.processing', { defaultValue: 'Processing…' }) : t('overview.noActiveJobs', { defaultValue: 'No active jobs' }))}
          accent={runningCount > 0 ? 'var(--lx-accent)' : 'var(--lx-state-up)'}
          badge={pipelineBadge}
          onClick={() => onNavigate('active')}
        />
        <NavTile
          icon="dns" label={t('overview.navProvision', { defaultValue: 'Provision' })}
          value={t('overview.stages', { defaultValue: '{{count}} stages', count: stats.by_phase.length })}
          sub={phaseSuccessRate !== null ? t('overview.avgSuccess', { defaultValue: '{{percent}}% avg success', percent: phaseSuccessRate }) : t('overview.terraformTofu', { defaultValue: 'Terraform · OpenTofu' })}
          accent="var(--lx-accent-3, var(--lx-accent))"
          onClick={() => onNavigate('provision')}
        />
        <NavTile
          icon="apps" label={t('overview.navCatalog', { defaultValue: 'Catalog' })}
          value={t('overview.services', { defaultValue: 'Services' })}
          sub={t('overview.deployByRepo', { defaultValue: 'Deploy by repo · branch' })}
          onClick={() => onNavigate('catalog')}
        />
        <NavTile
          icon="account_tree" label={t('overview.navTopology', { defaultValue: 'Topology' })}
          value={t('overview.hosts', { defaultValue: 'Hosts' })}
          sub={t('overview.sitesStages', { defaultValue: 'Sites · stages · assignments' })}
          onClick={() => onNavigate('assignments')}
        />
        <NavTile
          icon="history" label={t('overview.navHistory', { defaultValue: 'History' })}
          value={stats.total}
          sub={t('overview.successRate', { defaultValue: '{{percent}}% success rate', percent: Math.round(stats.success_rate) })}
          accent={tileRateColor}
          onClick={() => onNavigate('history')}
        />
        <NavTile
          icon="event_available" label={t('overview.navMaintenance', { defaultValue: 'Maintenance' })}
          value={scheduled > 0 ? t('overview.scheduled', { defaultValue: '{{count}} scheduled', count: scheduled }) : t('overview.noScheduled', { defaultValue: 'No scheduled deploys' })}
          sub={t('overview.maintenanceSub', { defaultValue: 'Windows · scheduled deploys' })}
          accent={scheduled > 0 ? MAINT_COLOR : undefined}
          onClick={() => onNavigate('maintenance')}
        />
      </div>

      {/* KPI row */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: '1rem', marginBottom: '1.25rem' }}>
        <KpiCard label={t('overview.kpiTotal', { defaultValue: 'Total Deployments' })} value={stats.total} sub={t('overview.kpiTotalSub', { defaultValue: '{{finished}} finished · {{running}} active', finished: stats.finished, running: stats.running })} />
        <KpiCard label={t('overview.kpiSuccess', { defaultValue: 'Success Rate' })} value={`${Math.round(stats.success_rate)}%`} color={rateColor} sub={t('overview.kpiSuccessSub', { defaultValue: '{{success}} ok · {{failed}} failed', success: stats.success, failed: stats.failed })} />
        <KpiCard label={t('overview.kpiAvg', { defaultValue: 'Avg Duration' })} value={stats.avg_duration_human} color="var(--lx-accent-2)" sub={t('overview.kpiAvgSub', { defaultValue: 'successful runs' })} />
        <KpiCard label={t('overview.kpiLast', { defaultValue: 'Last Deployment' })} value={(stats.last_deployment_status || '—')} color={lastColor} sub={stats.last_deployment_at ? new Date(stats.last_deployment_at).toLocaleString() : t('overview.noRunsYet', { defaultValue: 'No runs yet' })} />
        <KpiCard label={t('overview.kpiEngine', { defaultValue: 'Engine' })} value={isRunning ? t('overview.busy', { defaultValue: 'Busy' }) : t('overview.idle', { defaultValue: 'Idle' })} color={isRunning ? 'var(--lx-accent)' : 'var(--lx-state-up)'} />
      </div>

      {/* Host lifecycle phases — standalone tiles, like the KPI row above */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: '1rem', marginBottom: '1.25rem' }}>
        {stats.by_phase.map((p) => {
          const c = stemColor(p.color)
          return (
            <div key={p.phase} className="lx-card" style={{
              borderTop: `2px solid ${c}`, borderRadius: 'var(--lx-radius-sm)', padding: '0.75rem',
            }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <span style={{ fontSize: '0.8rem', fontWeight: 700, color: 'var(--lx-text)' }}>{p.label}</span>
                <span style={{ fontSize: '1.1rem', fontWeight: 800, fontFamily: 'var(--lx-font-mono)', color: c }}>{p.total}</span>
              </div>
              {p.total > 0 ? (
                <div style={{ marginTop: 8 }}>
                  <ProgressBar value={p.success_rate} color={c} />
                  <div style={{ display: 'flex', justifyContent: 'space-between', marginTop: 4, fontSize: '0.62rem', color: 'var(--lx-text-muted)' }}>
                    <span>{t('overview.phaseOkFail', { defaultValue: '{{success}} ok · {{failed}} fail', success: p.success, failed: p.failed })}</span>
                    <span>{Math.round(p.success_rate)}%</span>
                  </div>
                </div>
              ) : (
                <div style={{ marginTop: 8, fontSize: '0.66rem', fontStyle: 'italic', color: c }}>{t('overview.noRunsYet', { defaultValue: 'No runs yet' })}</div>
              )}
            </div>
          )
        })}
      </div>

      {/* Status breakdown + recent feed */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(300px, 1fr))', gap: '1rem', marginTop: '1rem' }}>
        <Card>
          <div style={{ padding: '0.75rem 1rem', borderBottom: '1px solid var(--lx-border-soft)', background: 'var(--lx-elevated-glass, var(--lx-elevated))', fontSize: '0.78rem', fontWeight: 700, color: 'var(--lx-text)' }}>
            {t('overview.statusBreakdown', { defaultValue: 'Status Breakdown' })}
          </div>
          <div style={{ padding: '1rem' }}>
            {byStatus.length === 0 && <div style={{ color: 'var(--lx-text-muted)', fontStyle: 'italic' }}>{t('overview.noDeploymentsRecorded', { defaultValue: 'No deployments recorded yet.' })}</div>}
            {byStatus.map(([status, count]) => {
              const pct = stats.total ? (count / stats.total) * 100 : 0
              return (
                <div key={status} style={{ marginBottom: '0.6rem' }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 3 }}>
                    <span style={{ fontSize: '0.72rem', fontWeight: 600, color: 'var(--lx-text)' }}>{status}</span>
                    <span style={{ fontSize: '0.66rem', fontFamily: 'var(--lx-font-mono)', color: 'var(--lx-text-muted)' }}>{count} · {Math.round(pct)}%</span>
                  </div>
                  <ProgressBar value={pct} color={statusColor(status)} />
                </div>
              )
            })}
          </div>
        </Card>

        <Card>
          <div style={{ padding: '0.75rem 1rem', borderBottom: '1px solid var(--lx-border-soft)', background: 'var(--lx-elevated-glass, var(--lx-elevated))', fontSize: '0.78rem', fontWeight: 700, color: 'var(--lx-text)' }}>
            {t('overview.recentDeployments', { defaultValue: 'Recent Deployments' })}
          </div>
          <div style={{ padding: '0.25rem 0', maxHeight: 280, overflow: 'auto' }}>
            {stats.recent.length === 0 && <div style={{ padding: '1rem', color: 'var(--lx-text-muted)', fontStyle: 'italic' }}>{t('overview.nothingHere', { defaultValue: 'Nothing here yet.' })}</div>}
            {stats.recent.map((j) => (
              <div key={j.id} style={{ display: 'flex', alignItems: 'center', gap: 10, padding: '0.4rem 1rem' }}>
                <span style={{ width: 4, height: 22, borderRadius: 'var(--lx-radius-sm)', background: stemColor(j.color), flexShrink: 0 }} />
                <div style={{ flex: 1, minWidth: 0 }}>
                  <div style={{ fontSize: '0.74rem', color: 'var(--lx-text)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>#{j.id} {j.type_label}</div>
                  <div style={{ fontSize: '0.62rem', color: 'var(--lx-text-muted)' }}>{j.start_label} · {j.duration_human}</div>
                </div>
                <StatusBadge status={j.status} />
              </div>
            ))}
          </div>
        </Card>
      </div>
    </div>
  )
}

// ─── Provision (Terraform) ───────────────────────────────────────────────────

function Provision({ confirm, toast, isRunning, statsTick }: {
  confirm: ConfirmFn; toast: ToastFn; isRunning: boolean; statsTick: number
}) {
  const { t } = useTranslation('iac')
  const [hosts, setHosts] = useState<TerraformHost[] | null>(null)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(() => {
    iacApi.terraformHosts()
      .then((h) => { setHosts(h); setError(null) })
      .catch((e) => setError(e instanceof Error ? e.message : t('provision.loadError', { defaultValue: 'Terraform-Hosts konnten nicht geladen werden' })))
  }, [])

  useEffect(() => { load() }, [load, statsTick])

  function checkEnv() {
    // The backend `deployment_started` notification is the single source of
    // truth; an optimistic toast here just duplicated it.
    iacApi.infraPlan()
      .catch((e) => toast(e instanceof Error ? e.message : t('provision.planError', { defaultValue: 'Plan fehlgeschlagen' }), 'err'))
  }
  function deployInfra() {
    confirm({
      title: t('provision.deployInfraConfirmTitle', { defaultValue: 'Deploy entire infrastructure?' }),
      body: t('provision.deployInfraConfirmBody', { defaultValue: 'This runs `tofu apply` across every Terraform environment and will create, change or destroy real infrastructure to match the desired plan. Run Check Env first to review the plan.' }),
      confirmLabel: t('provision.deployInfraConfirmLabel', { defaultValue: 'Deploy Infra' }),
      onConfirm: () => {
        // The backend `deployment_started` notification is the single source of
        // truth; an optimistic toast here just duplicated it.
        iacApi.infraApply()
          .catch((e) => toast(e instanceof Error ? e.message : t('provision.deployError', { defaultValue: 'Deploy fehlgeschlagen' }), 'err'))
      },
    })
  }

  const managed = (hosts || []).filter((h) => h.managed)
  const unmanaged = (hosts || []).filter((h) => !h.managed)

  // Group by site → stage
  const grouped = useMemo(() => {
    const m: Record<string, Record<string, TerraformHost[]>> = {}
    for (const h of hosts || []) {
      ;(m[h.site] ||= {})
      ;(m[h.site][h.stage] ||= []).push(h)
    }
    return m
  }, [hosts])

  return (
    <div>
      <div className="iac-view-header" style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1rem', gap: 8, flexWrap: 'wrap' }}>
        <h2 style={{ margin: 0, fontSize: '1rem', fontWeight: 700, color: 'var(--lx-text)' }}>{t('provision.title', { defaultValue: 'Provisioning (Terraform)' })}</h2>
        <div className="iac-header-actions" style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
          <Button label={t('provision.checkEnv', { defaultValue: 'Check Env' })} icon="fact_check" onClick={checkEnv} disabled={isRunning} title={t('provision.checkEnvTitle', { defaultValue: 'Read-only Terraform plan across all environments' })} />
          <Button label={t('provision.deployInfra', { defaultValue: 'Deploy Infra' })} icon="rocket_launch" variant="danger" onClick={deployInfra} disabled={isRunning} title={t('provision.deployInfraTitle', { defaultValue: 'Apply Terraform across the entire infrastructure' })} />
          <Button label={t('provision.refresh', { defaultValue: 'Refresh' })} icon="refresh" onClick={load} />
        </div>
      </div>

      {error && <ErrorBox msg={error} />}
      {!hosts && !error && <div style={{ color: 'var(--lx-text-muted)', padding: '2rem', textAlign: 'center' }}>{t('provision.loading', { defaultValue: 'Lade Hosts…' })}</div>}

      {hosts && (
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(170px, 1fr))', gap: '1rem', marginBottom: '1.25rem' }}>
          <KpiCard label={t('provision.kpiTotalHosts', { defaultValue: 'Total Hosts' })} value={hosts.length} />
          <KpiCard label={t('provision.kpiManaged', { defaultValue: 'Terraform-Managed' })} value={managed.length} color="var(--lx-accent-3)" sub={t('provision.kpiManagedSub', { defaultValue: 'have a terraform block' })} />
          <KpiCard label={t('provision.kpiUnmanaged', { defaultValue: 'Unmanaged' })} value={unmanaged.length} color="var(--lx-warning)" sub={t('provision.kpiUnmanagedSub', { defaultValue: 'Ansible-only / manual' })} />
        </div>
      )}

      {hosts && hosts.length === 0 && (
        <Card><div style={{ padding: '2rem', textAlign: 'center', color: 'var(--lx-text-muted)' }}>{t('provision.empty', { defaultValue: "No hosts found. Ensure 'iac_controller/environments' is synced." })}</div></Card>
      )}

      {Object.entries(grouped).sort().map(([site, stages]) => (
        <div key={site} style={{ marginBottom: '1.25rem' }}>
          <div style={{ fontSize: '0.95rem', fontWeight: 800, letterSpacing: '0.08em', color: 'var(--lx-text)', borderBottom: '1px solid var(--lx-border-soft)', paddingBottom: 6, marginBottom: 10 }}>
            {site.toUpperCase()}
          </div>
          {Object.entries(stages).sort().map(([stage, items]) => (
            <div key={stage} style={{ marginBottom: 12 }}>
              <div style={{ fontSize: '0.72rem', fontWeight: 700, color: 'var(--lx-accent-3, var(--lx-accent))', textTransform: 'uppercase', letterSpacing: '0.06em', marginBottom: 8 }}>{stage}</div>
              <div className="iac-card-grid" style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))', gap: '0.75rem' }}>
                {items.map((h) => {
                  const c = h.managed ? 'var(--lx-accent-3)' : 'var(--lx-state-unknown)'
                  return (
                    <Card key={h.host} accent={c}>
                      <div style={{ padding: '0.85rem' }}>
                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start' }}>
                          <div style={{ minWidth: 0 }}>
                            <div style={{ fontWeight: 700, color: 'var(--lx-text)', fontSize: '0.85rem', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{h.host}</div>
                            <div style={{ fontSize: '0.62rem', color: 'var(--lx-text-muted)' }}>{h.site} / {h.stage}</div>
                          </div>
                          <StatusBadge status={h.state === 'unknown' ? t('common.unknown', { defaultValue: 'UNKNOWN' }) : h.state.toUpperCase()} />
                        </div>
                        <div style={{ marginTop: 8, fontSize: '0.66rem', fontFamily: 'var(--lx-font-mono)', color: 'var(--lx-text-muted)', display: 'grid', gap: 2 }}>
                          <div>{t('provision.addr', { defaultValue: 'addr: {{value}}', value: h.ansible_host })}</div>
                          <div style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{t('provision.provider', { defaultValue: 'provider: {{value}}', value: h.provider })}</div>
                          <div>{t('provision.workspace', { defaultValue: 'workspace: {{value}}', value: h.workspace })}</div>
                        </div>
                        {!h.managed && (
                          <div style={{ marginTop: 8, fontSize: '0.62rem', fontStyle: 'italic', color: 'var(--lx-text-muted)' }}>{t('provision.noTerraformBlock', { defaultValue: 'No terraform block' })}</div>
                        )}
                      </div>
                    </Card>
                  )
                })}
              </div>
            </div>
          ))}
        </div>
      ))}
    </div>
  )
}

// ─── Assignments / Topography ────────────────────────────────────────────────

function Assignments({ confirm, toast, isRunning }: { confirm: ConfirmFn; toast: ToastFn; isRunning: boolean }) {
  const { t } = useTranslation('iac')
  const [items, setItems] = useState<Assignment[] | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [search, setSearch] = useState('')

  const load = useCallback(() => {
    iacApi.assignments()
      .then((a) => { setItems(a); setError(null) })
      .catch((e) => setError(e instanceof Error ? e.message : t('assignments.loadError', { defaultValue: 'Assignments konnten nicht geladen werden' })))
  }, [])
  useEffect(() => { load() }, [load])

  function run(payload: PipelinePayload, confirmTitle: string, body: string) {
    confirm({
      title: confirmTitle,
      body,
      confirmLabel: t('common.run', { defaultValue: 'Run' }),
      onConfirm: () => {
        // The backend `deployment_started` notification is the single source of
        // truth; toasting the response message here just duplicated it.
        iacApi.runPipeline(payload)
          .catch((e) => toast(e instanceof Error ? e.message : t('assignments.triggerError', { defaultValue: 'Trigger fehlgeschlagen' }), 'err'))
      },
    })
  }

  const term = search.toLowerCase()
  const filtered = (items || []).filter((it) =>
    !term || it.host.toLowerCase().includes(term) || it.site.toLowerCase().includes(term)
    || it.stage.toLowerCase().includes(term) || it.services.some((s) => s.toLowerCase().includes(term)),
  )

  const grouped = useMemo(() => {
    const m: Record<string, Record<string, Assignment[]>> = {}
    for (const it of filtered) {
      ;(m[it.site] ||= {})
      ;(m[it.site][it.stage] ||= []).push(it)
    }
    return m
  }, [filtered])

  return (
    <div>
      <div className="iac-view-header" style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1rem', gap: 8, flexWrap: 'wrap' }}>
        <h2 style={{ margin: 0, fontSize: '1rem', fontWeight: 700, color: 'var(--lx-text)' }}>{t('assignments.title', { defaultValue: 'Infrastructure Topography' })}</h2>
        <div className="iac-header-actions" style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
          <input className="lx-input iac-search" value={search} onChange={(e) => setSearch(e.target.value)} placeholder={t('assignments.searchPlaceholder', { defaultValue: 'Host / Service…' })} style={{ width: 180 }} />
          <Button label={t('assignments.globalBootstrap', { defaultValue: 'Global Bootstrap' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'bootstrap_compliance', limit: 'all' }, t('assignments.globalBootstrapTitle', { defaultValue: 'Global compliance bootstrap?' }), t('assignments.globalBootstrapBody', { defaultValue: 'Runs the compliance/baseline playbook (as root) across ALL hosts.' }))} />
          <Button label={t('assignments.globalAdopt', { defaultValue: 'Global Adopt' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'adopt_host', limit: 'all' }, t('assignments.globalAdoptTitle', { defaultValue: 'Global adopt?' }), t('assignments.globalAdoptBody', { defaultValue: 'Imports every managed container (all sites) into Terraform state.' }))} />
          <Button label={t('assignments.globalRollout', { defaultValue: 'Global Rollout' })} variant="danger" disabled={isRunning} onClick={() => run({ pipeline_type: 'rollout', limit: 'all' }, t('assignments.globalRolloutTitle', { defaultValue: 'Global rollout?' }), t('assignments.globalRolloutBody', { defaultValue: 'Triggers a full infrastructure rollout across ALL hosts.' }))} />
        </div>
      </div>

      {error && <ErrorBox msg={error} />}
      {!items && !error && <div style={{ color: 'var(--lx-text-muted)', padding: '2rem', textAlign: 'center' }}>{t('assignments.loading', { defaultValue: 'Lade Assignments…' })}</div>}
      {items && items.length === 0 && (
        <Card><div style={{ padding: '2rem', textAlign: 'center', color: 'var(--lx-text-muted)' }}>{t('assignments.empty', { defaultValue: "No assignments found. Ensure 'iac_controller/environments' is populated." })}</div></Card>
      )}

      {Object.entries(grouped).sort().map(([site, stages]) => (
        <div key={site} style={{ marginBottom: '1.25rem' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 10, borderBottom: '1px solid var(--lx-border-soft)', paddingBottom: 6, marginBottom: 10, flexWrap: 'wrap' }}>
            <span style={{ fontSize: '0.95rem', fontWeight: 800, letterSpacing: '0.08em', color: 'var(--lx-text)' }}>{site.toUpperCase()}</span>
            <span style={{ display: 'flex', gap: 6, marginLeft: 'auto', flexWrap: 'wrap' }}>
              <Button label={t('assignments.siteBootstrap', { defaultValue: 'Site Bootstrap' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'bootstrap_compliance', limit: site }, t('assignments.siteBootstrapTitle', { defaultValue: 'Bootstrap site {{site}}?', site }), t('assignments.siteBootstrapBody', { defaultValue: 'Runs compliance/baseline (as root) across all {{site}} hosts.', site: site.toUpperCase() }))} />
              <Button label={t('assignments.siteAdopt', { defaultValue: 'Site Adopt' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'adopt_host', limit: site }, t('assignments.siteAdoptTitle', { defaultValue: 'Adopt site {{site}}?', site }), t('assignments.siteAdoptBody', { defaultValue: 'Imports all managed {{site}} containers into Terraform state.', site: site.toUpperCase() }))} />
              <Button label={t('assignments.siteRollout', { defaultValue: 'Site Rollout' })} variant="danger" disabled={isRunning} onClick={() => run({ pipeline_type: 'rollout', limit: site }, t('assignments.siteRolloutTitle', { defaultValue: 'Rollout site {{site}}?', site }), t('assignments.siteRolloutBody', { defaultValue: 'Rolls out all hosts in {{site}}.', site: site.toUpperCase() }))} />
            </span>
          </div>
          {Object.entries(stages).sort().map(([stage, hosts]) => (
            <div key={stage} style={{ marginBottom: 12, paddingLeft: 12, borderLeft: '2px solid var(--lx-border-soft)' }}>
              <div style={{ fontSize: '0.72rem', fontWeight: 700, color: 'var(--lx-state-up)', textTransform: 'uppercase', letterSpacing: '0.06em', marginBottom: 8 }}>{stage}</div>
              <div className="iac-card-grid" style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))', gap: '0.75rem' }}>
                {hosts.map((it) => (
                  <Card key={it.host} accent="var(--lx-state-up)">
                    <div style={{ padding: '0.85rem' }}>
                      <div style={{ fontWeight: 700, color: 'var(--lx-text)', fontSize: '0.85rem', marginBottom: 8, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{it.host}</div>
                      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                        <Button label={t('assignments.adopt', { defaultValue: 'Adopt' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'adopt_host', host_name: it.host }, t('assignments.adoptTitle', { defaultValue: 'Adopt host {{host}}?', host: it.host }), t('assignments.adoptBody', { defaultValue: 'Imports the existing container for {{host}} into Terraform state (import + plan, no apply).', host: it.host }))} />
                        <Button label={t('assignments.init', { defaultValue: 'Init' })} disabled={isRunning} onClick={() => run({ pipeline_type: 'init_host', host_name: it.host }, t('assignments.initTitle', { defaultValue: 'Init host {{host}}?', host: it.host }), t('assignments.initBody', { defaultValue: 'Provisions the container for {{host}} via Terraform only (no Ansible, no services). Real infrastructure will be created.', host: it.host }))} />
                        <Button label={t('assignments.bootstrap', { defaultValue: 'Bootstrap' })} variant="warn" disabled={isRunning} onClick={() => run({ pipeline_type: 'bootstrap_compliance', host_name: it.host }, t('assignments.bootstrapTitle', { defaultValue: 'Bootstrap host {{host}}?', host: it.host }), t('assignments.bootstrapBody', { defaultValue: 'Runs the initial compliance/baseline playbook as root on {{host}}.', host: it.host }))} />
                        <Button label={t('assignments.compliance', { defaultValue: 'Compliance' })} disabled={isRunning} onClick={() => run({ pipeline_type: 'compliance', host_name: it.host }, t('assignments.complianceTitle', { defaultValue: 'Run compliance on {{host}}?', host: it.host }), t('assignments.complianceBody', { defaultValue: 'Re-runs the compliance baseline as the svc user (ansible-agent) on {{host}} — no service deployment.', host: it.host }))} />
                        <Button label={t('assignments.deployServices', { defaultValue: 'Deploy Services' })} variant="danger" disabled={isRunning} onClick={() => run({ pipeline_type: 'rollout', limit: it.host }, t('assignments.deployServicesTitle', { defaultValue: 'Deploy services to {{host}}?', host: it.host }), t('assignments.deployServicesBody', { defaultValue: "Deploys this host's services to {{host}}.", host: it.host }))} />
                      </div>
                      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 5, marginTop: 10 }}>
                        {it.services.map((s) => (
                          <span key={s} style={{ fontSize: '0.62rem', color: 'var(--lx-text-muted)', background: 'var(--lx-elevated-glass, var(--lx-elevated))', border: '1px solid var(--lx-border-soft)', borderRadius: 'var(--lx-radius-sm)', padding: '1px 7px' }}>{s}</span>
                        ))}
                      </div>
                    </div>
                  </Card>
                ))}
              </div>
            </div>
          ))}
        </div>
      ))}
    </div>
  )
}

// ─── Settings page (own route: /iac/settings) ────────────────────────────────

function Field({ label, children, hint }: { label: string; children: React.ReactNode; hint?: string }) {
  return (
    <div style={{ marginBottom: '16px' }}>
      <label className="lx-label">{label}</label>
      {children}
      {hint && <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', marginTop: 5 }}>{hint}</div>}
    </div>
  )
}

function SectionCard({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <Card>
      <div style={{ padding: '14px 20px', borderBottom: '1px solid var(--lx-border-soft)' }}>
        <span className="lx-section-title">{title}</span>
      </div>
      <div style={{ padding: '20px' }}>{children}</div>
    </Card>
  )
}

// Categories rendered generically from the orchestrator's settings schema. The
// Pipeline / GitLab-Webhooks / Token sections above stay hand-rolled (they carry
// bespoke actions); everything else is driven straight off /settings/schema so it
// can never drift from the backend.
const SCHEMA_CATEGORIES = ['Ansible', 'Terraform', 'Repository Roles']

function SchemaField({ field, value, configured, onChange }: {
  field: SettingField
  value: unknown
  configured: boolean
  onChange: (v: unknown) => void
}) {
  const { t } = useTranslation('iac')
  const secretPlaceholder = t('settings.secretPlaceholder', { defaultValue: '•••••••• (gesetzt — zum Ändern überschreiben)' })
  if (field.kind === 'bool') {
    return <input type="checkbox" checked={Boolean(value)} onChange={(e) => onChange(e.target.checked)} />
  }
  if (field.kind === 'select') {
    return (
      <select className="lx-input" value={String(value ?? '')} onChange={(e) => onChange(e.target.value)}>
        {field.options.map((opt) => (
          <option key={opt} value={opt}>{opt === '' ? t('settings.selectNone', { defaultValue: 'None (Local or Public)' }) : opt}</option>
        ))}
      </select>
    )
  }
  if (field.kind === 'textarea') {
    return (
      <textarea
        className="lx-input lx-mono"
        rows={4}
        value={String(value ?? '')}
        placeholder={field.sensitive && configured ? secretPlaceholder : ''}
        onChange={(e) => onChange(e.target.value)}
      />
    )
  }
  const type = field.kind === 'int' ? 'number' : field.kind === 'password' ? 'password' : 'text'
  return (
    <input
      className="lx-input"
      type={type}
      value={String(value ?? '')}
      placeholder={field.sensitive && configured ? secretPlaceholder : ''}
      onChange={(e) => onChange(field.kind === 'int' ? Number(e.target.value) : e.target.value)}
    />
  )
}

function AdvancedSettings({ toast, confirm }: { toast: ToastFn; confirm: ConfirmFn }) {
  const { t } = useTranslation('iac')
  const [schema, setSchema] = useState<SettingField[] | null>(null)
  const [values, setValues] = useState<Record<string, unknown>>({})
  const [creds, setCreds] = useState<string[]>([])
  const [error, setError] = useState<string | null>(null)
  const [newAlias, setNewAlias] = useState('')
  const [newSecret, setNewSecret] = useState('')

  const reload = useCallback(() => {
    iacApi.settingsSchema().then((r) => setSchema(r.schema)).catch((e) => setError(e instanceof Error ? e.message : t('settings.schemaLoadError', { defaultValue: 'Schema konnte nicht geladen werden' })))
    iacApi.settingsValues().then((r) => setValues(r.values)).catch(() => { /* non-fatal */ })
    iacApi.listCredentials().then((r) => setCreds(r.credentials)).catch(() => { /* non-fatal */ })
  }, [])
  useEffect(() => { reload() }, [reload])

  function setVal(key: string, v: unknown) { setValues((prev) => ({ ...prev, [key]: v })) }

  function saveCategory(category: string) {
    if (!schema) return
    const updates: Record<string, unknown> = {}
    const secrets: Array<[string, string]> = []
    for (const f of schema.filter((x) => x.category === category)) {
      const v = values[f.key]
      if (f.sensitive) {
        // Secret slots go through their own route (credentials permission);
        // a blank field keeps the stored value.
        if (typeof v === 'string' && v.trim() !== '') secrets.push([f.key, v])
      } else {
        updates[f.key] = v
      }
    }
    Promise.all(secrets.map(([k, v]) => iacApi.setSecretSlot(k, v)))
      .then(() => iacApi.saveSettingsValues(updates))
      .then((r) => { setValues(r.values); toast(t('settings.savedCategory', { defaultValue: '{{category}} gespeichert ({{count}} Feld(er)).', category, count: r.saved.length })) })
      .catch((e) => toast(e instanceof Error ? e.message : t('settings.saveError', { defaultValue: 'Speichern fehlgeschlagen' }), 'err'))
  }

  function addCredential() {
    const a = newAlias.trim(); const s = newSecret.trim()
    if (!a || !s) { toast(t('settings.credNameSecretRequired', { defaultValue: 'Name und Secret sind erforderlich.' }), 'err'); return }
    iacApi.addCredential(a, s)
      .then(() => { setNewAlias(''); setNewSecret(''); reload(); toast(t('settings.credSaved', { defaultValue: "Credential '{{alias}}' gespeichert.", alias: a })) })
      .catch((e) => toast(e instanceof Error ? e.message : t('settings.saveError', { defaultValue: 'Speichern fehlgeschlagen' }), 'err'))
  }

  function removeCredential(alias: string) {
    confirm({
      title: t('settings.removeCredConfirmTitle', { defaultValue: "Credential '{{alias}}' entfernen?", alias }),
      body: t('settings.removeCredConfirmBody', { defaultValue: 'Entfernt den Alias aus der Registry (verschwindet aus den Auswahllisten). Das Secret selbst bleibt in Vault.' }),
      confirmLabel: t('settings.removeCredConfirmLabel', { defaultValue: 'Entfernen' }),
      onConfirm: () => {
        iacApi.deleteCredential(alias)
          .then(() => { reload(); toast(t('settings.credRemoved', { defaultValue: "Credential '{{alias}}' entfernt.", alias })) })
          .catch((e) => toast(e instanceof Error ? e.message : t('settings.removeCredError', { defaultValue: 'Entfernen fehlgeschlagen' }), 'err'))
      },
    })
  }

  if (error) return <ErrorBox msg={error} />
  if (!schema) return null

  return (
    <>
      {SCHEMA_CATEGORIES.map((cat) => {
        const fields = schema.filter((f) => f.category === cat)
        if (!fields.length) return null
        return (
          <SectionCard key={cat} title={cat}>
            {fields.map((f) => {
              const configured = Boolean(values[`${f.key}__configured`])
              if (f.kind === 'bool') {
                return (
                  <div key={f.key} style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 16 }}>
                    <SchemaField field={f} value={values[f.key]} configured={configured} onChange={(v) => setVal(f.key, v)} />
                    <label style={{ fontSize: '0.8rem', color: 'var(--lx-text)' }}>{f.label}</label>
                  </div>
                )
              }
              return (
                <Field key={f.key} label={f.sensitive && configured ? `${f.label} ✓` : f.label} hint={f.description || undefined}>
                  <SchemaField field={f} value={values[f.key]} configured={configured} onChange={(v) => setVal(f.key, v)} />
                </Field>
              )
            })}
            <div style={{ display: 'flex', justifyContent: 'flex-end' }}>
              <Button label={t('settings.saveCategory', { defaultValue: 'Save {{category}}', category: cat })} variant="primary" onClick={() => saveCategory(cat)} />
            </div>
          </SectionCard>
        )
      })}

      <SectionCard title={t('settings.gitCredManager', { defaultValue: 'Git Credential Manager' })}>
        <div style={{ fontSize: '0.7rem', color: 'var(--lx-text-muted)', marginBottom: 12 }}>
          {t('settings.gitCredManagerDesc', { defaultValue: 'Tokens/Keys werden verschlüsselt in Vault gespeichert und stehen oben als Auswahl bereit (GitLab API Credential, Repository-Rollen).' })}
        </div>
        {creds.length === 0 ? (
          <div style={{ fontSize: '0.74rem', color: 'var(--lx-text-muted)', marginBottom: 14 }}>{t('settings.noCredentials', { defaultValue: 'Noch keine Credentials hinterlegt.' })}</div>
        ) : (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 6, marginBottom: 14 }}>
            {creds.map((alias) => (
              <div key={alias} style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: '6px 12px', border: '1px solid var(--lx-border-soft)', borderRadius: 'var(--lx-radius-sm)' }}>
                <span className="lx-mono" style={{ fontSize: '0.76rem', color: 'var(--lx-text)' }}>{alias}</span>
                <button onClick={() => removeCredential(alias)} style={{ background: 'none', border: 'none', color: 'var(--lx-state-down)', cursor: 'pointer', fontSize: '0.72rem' }}>{t('settings.remove', { defaultValue: 'Entfernen' })}</button>
              </div>
            ))}
          </div>
        )}
        <div className="iac-cred-add" style={{ display: 'grid', gridTemplateColumns: '1fr 1fr auto', gap: 8, alignItems: 'center' }}>
          <input className="lx-input" placeholder={t('settings.credNamePlaceholder', { defaultValue: 'Name (z.B. gitlab_main)' })} value={newAlias} onChange={(e) => setNewAlias(e.target.value)} />
          <input className="lx-input" type="password" placeholder={t('settings.credSecretPlaceholder', { defaultValue: 'Token oder Private Key' })} value={newSecret} onChange={(e) => setNewSecret(e.target.value)} />
          <Button label={t('settings.add', { defaultValue: 'Hinzufügen' })} variant="primary" onClick={addCredential} />
        </div>
      </SectionCard>
    </>
  )
}

function SettingsPage({ confirm, toast }: { confirm: ConfirmFn; toast: ToastFn }) {
  const { t } = useTranslation('iac')
  const [cfg, setCfg] = useState<IaCSettings | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [tokenInfo, setTokenInfo] = useState<{ configured: boolean; masked: string } | null>(null)
  const [tokenReveal, setTokenReveal] = useState<string | null>(null)
  const [isSyncing, setIsSyncing] = useState(false)

  useEffect(() => {
    iacApi.getSettings().then(setCfg).catch((e) => setError(e instanceof Error ? e.message : t('settings.loadError', { defaultValue: 'Einstellungen konnten nicht geladen werden' })))
    iacApi.getWebhookToken().then(setTokenInfo).catch(() => { /* non-fatal */ })
  }, [])

  function patch(p: Partial<IaCSettings>) {
    setCfg((c) => (c ? { ...c, ...p } : c))
  }

  function save() {
    if (!cfg) return
    iacApi.saveSettings(cfg)
      .then((s) => { setCfg(s); toast(t('settings.saved', { defaultValue: 'Einstellungen gespeichert.' })) })
      .catch((e) => toast(e instanceof Error ? e.message : t('settings.saveError', { defaultValue: 'Speichern fehlgeschlagen' }), 'err'))
  }

  function generateToken() {
    confirm({
      title: t('settings.generateTokenConfirmTitle', { defaultValue: 'Generate a new webhook token?' }),
      body: t('settings.generateTokenConfirmBody', { defaultValue: 'This replaces the current GitLab webhook token in Vault. Existing GitLab webhooks must be re-synced with the new token afterwards.' }),
      confirmLabel: t('settings.generateTokenConfirmLabel', { defaultValue: 'Generate' }),
      onConfirm: () => {
        iacApi.generateWebhookToken()
          .then((r) => { setTokenReveal(r.token); setTokenInfo({ configured: true, masked: '•'.repeat(32) }); toast(t('settings.tokenGenerated', { defaultValue: 'Neuer Webhook-Token erzeugt und in Vault gespeichert.' })) })
          .catch((e) => toast(e instanceof Error ? e.message : t('settings.tokenError', { defaultValue: 'Token-Erzeugung fehlgeschlagen' }), 'err'))
      },
    })
  }

  function syncWebhooks() {
    confirm({
      title: t('settings.syncWebhooksConfirmTitle', { defaultValue: 'Sync GitLab webhooks?' }),
      body: t('settings.syncWebhooksConfirmBody', { defaultValue: 'Upserts merge-request webhooks for all projects in the configured GitLab group to point at the Lyndrix orchestrator endpoint.' }),
      confirmLabel: t('settings.syncWebhooksConfirmLabel', { defaultValue: 'Sync' }),
      onConfirm: () => {
        iacApi.syncWebhooks()
          .then((r) => toast(t('settings.syncWebhooksResult', { defaultValue: 'Webhook sync ok — projects={{projects}}, created={{created}}, updated={{updated}}, failed={{failed}}.', projects: r.projects_total ?? '?', created: r.created ?? 0, updated: r.updated ?? 0, failed: r.failed ?? 0 })))
          .catch((e) => toast(e instanceof Error ? e.message : t('settings.syncError', { defaultValue: 'Sync fehlgeschlagen' }), 'err'))
      },
    })
  }

  return (
    <div className="iac-page" style={{ maxWidth: 760, margin: '0 auto', padding: '1.5rem 1.5rem 3rem' }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: '1.25rem' }}>
        <button onClick={goBack} style={{ background: 'none', border: '1px solid var(--lx-border-soft)', borderRadius: 'var(--lx-radius-sm)', color: 'var(--lx-text-muted)', cursor: 'pointer', padding: '3px 10px', fontSize: '0.72rem' }}>{t('settings.back', { defaultValue: '← Back' })}</button>
        <h1 style={{ margin: 0, fontSize: '1.15rem', fontWeight: 800, color: 'var(--lx-text)' }}>{t('settings.pageTitle', { defaultValue: 'IaC Orchestrator · Settings' })}</h1>
      </div>

      {error && <ErrorBox msg={error} />}
      {!cfg && !error && <div style={{ color: 'var(--lx-text-muted)' }}>{t('settings.loading', { defaultValue: 'Lade…' })}</div>}

      {cfg && (
        <div style={{ display: 'grid', gap: '1rem' }}>
          <SectionCard title={t('settings.pipelineConfig', { defaultValue: 'Pipeline Configuration' })}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: '0.6rem' }}>
              <input type="checkbox" checked={cfg.auto_apply} onChange={(e) => patch({ auto_apply: e.target.checked })} id="auto_apply" />
              <label htmlFor="auto_apply" style={{ fontSize: '0.8rem', color: 'var(--lx-text)' }}>{t('settings.enableAutoApply', { defaultValue: 'Enable Auto-Apply' })}</label>
            </div>
            <div style={{ fontSize: '0.66rem', color: 'var(--lx-warning)', fontStyle: 'italic', marginBottom: '0.8rem' }}>
              {t('settings.autoApplyWarning', { defaultValue: 'Warning: Auto-Apply executes infrastructure changes immediately on webhook receipt.' })}
            </div>
            <Field label={t('settings.testDeployHosts', { defaultValue: 'Test Deploy Allowed Hosts (comma-separated)' })} hint={t('settings.testDeployHostsHint', { defaultValue: 'Used by /api/iac/deploy/test-host/{host}; blocks rollout to non-allowlisted hosts.' })}>
              <input className="lx-input" value={cfg.test_deploy_allowed_hosts} onChange={(e) => patch({ test_deploy_allowed_hosts: e.target.value })} placeholder="e.g. pve-test-01" />
            </Field>
          </SectionCard>

          <SectionCard title={t('settings.gitlabWebhooks', { defaultValue: 'GitLab Webhooks' })}>
            <Field label={t('settings.gitlabBaseUrl', { defaultValue: 'GitLab Base URL' })}>
              <input className="lx-input" value={cfg.gitlab_url} onChange={(e) => patch({ gitlab_url: e.target.value })} />
            </Field>
            <Field label={t('settings.gitlabGroupId', { defaultValue: 'GitLab Group ID' })}>
              <input className="lx-input" value={cfg.group_id} onChange={(e) => patch({ group_id: e.target.value })} />
            </Field>
            <Field label={t('settings.lyndrixBaseUrl', { defaultValue: 'Lyndrix Base URL' })}>
              <input className="lx-input" value={cfg.lyndrix_base_url} onChange={(e) => patch({ lyndrix_base_url: e.target.value })} />
            </Field>
            <Field label={t('settings.gitlabApiCredential', { defaultValue: 'GitLab API Credential (Vault key)' })}>
              <input className="lx-input" value={cfg.gitlab_token_key} onChange={(e) => patch({ gitlab_token_key: e.target.value })} />
            </Field>
            <Field label={t('settings.webhookEndpointPreview', { defaultValue: 'Webhook Endpoint Preview' })}>
              <input className="lx-input lx-mono" style={{ color: 'var(--lx-text-muted)' }} value={cfg.webhook_endpoint} readOnly />
            </Field>
            <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
              <label style={{ fontSize: '0.78rem', color: 'var(--lx-text)', display: 'flex', alignItems: 'center', gap: 6 }}>
                <input type="checkbox" checked={cfg.autosync_enabled} onChange={(e) => patch({ autosync_enabled: e.target.checked })} />
                {t('settings.autosyncRepos', { defaultValue: 'Auto-sync new repos' })}
              </label>
              <label style={{ fontSize: '0.72rem', color: 'var(--lx-text-muted)', display: 'flex', alignItems: 'center', gap: 6 }}>
                {t('settings.intervalSeconds', { defaultValue: 'Interval (s)' })}
                <input type="number" min={300} step={60} className="lx-input" style={{ width: 110 }} value={cfg.sync_interval} onChange={(e) => patch({ sync_interval: Number(e.target.value) })} />
              </label>
            </div>
            <div style={{ display: 'flex', gap: 8, marginTop: 12 }}>
              <Button label={t('settings.syncWebhooksNow', { defaultValue: 'Sync Webhooks Now' })} variant="primary" onClick={syncWebhooks} />
            </div>
          </SectionCard>

          <SectionCard title={t('settings.security', { defaultValue: 'Security · Webhook Token' })}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
              <input className="lx-input lx-mono" style={{ flex: 1, minWidth: 220 }} readOnly value={tokenReveal ?? (tokenInfo?.configured ? tokenInfo.masked : t('settings.tokenNotSet', { defaultValue: '(not set)' }))} />
              <Button label={t('settings.generateToken', { defaultValue: 'Generate Token' })} variant="warn" onClick={generateToken} />
            </div>
            {tokenReveal && (
              <div style={{ fontSize: '0.64rem', color: 'var(--lx-warning)', marginTop: 6 }}>{t('settings.copyTokenOnce', { defaultValue: 'Copy this token now — it will not be shown again.' })}</div>
            )}
          </SectionCard>

          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
            <Button label={t('settings.saveSettings', { defaultValue: 'Save Settings' })} variant="primary" onClick={save} />
          </div>

          {/* Schema-driven sections: Ansible, Terraform, Repository Roles + credentials. */}
          <AdvancedSettings toast={toast} confirm={confirm} />

          <SectionCard title={t('settings.maintenance', { defaultValue: 'Maintenance' })}>
            <div style={{ display: 'grid', gap: '1rem' }}>
              <div>
                <div style={{ fontSize: '0.78rem', fontWeight: 600, color: 'var(--lx-text)', marginBottom: 4 }}>
                  {t('settings.syncReposTitle', { defaultValue: 'Sync Core Repositories' })}
                </div>
                <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', marginBottom: 8 }}>
                  {t('settings.syncReposDesc', { defaultValue: 'Pulls the latest commits for iac_controller, inventory_state, config_engine and aac_factory. Safe to run while idle.' })}
                </div>
                <Button
                  label={isSyncing ? t('settings.syncReposBusy', { defaultValue: 'Syncing…' }) : t('settings.syncReposBtn', { defaultValue: 'Sync Repositories' })}
                  icon="sync"
                  disabled={isSyncing}
                  onClick={() => {
                    setIsSyncing(true)
                    iacApi.syncRepos()
                      .then((r) => toast(r.message ?? t('settings.syncReposQueued', { defaultValue: 'Repository sync started.' })))
                      .catch((e) => toast(e instanceof Error ? e.message : t('settings.syncReposError', { defaultValue: 'Sync fehlgeschlagen' }), 'err'))
                      .finally(() => setTimeout(() => setIsSyncing(false), 3000))
                  }}
                />
              </div>

              <div style={{ borderTop: '1px solid var(--lx-border-soft)', paddingTop: '1rem' }}>
                <div style={{ fontSize: '0.78rem', fontWeight: 600, color: 'var(--lx-text)', marginBottom: 4 }}>
                  {t('settings.clearFailedJobsTitle', { defaultValue: 'Clear Failed Jobs' })}
                </div>
                <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', marginBottom: 8 }}>
                  {t('settings.clearFailedJobsDesc', { defaultValue: 'Removes only FAILED, ERROR and ABORTED job records. Successful and running jobs are kept — useful for clearing test noise.' })}
                </div>
                <Button
                  label={t('settings.clearFailedJobsBtn', { defaultValue: 'Clear Failed Jobs' })}
                  icon="delete_forever"
                  variant="danger"
                  onClick={() => confirm({
                    title: t('settings.clearFailedJobsConfirmTitle', { defaultValue: 'Clear failed jobs?' }),
                    body: t('settings.clearFailedJobsConfirmBody', { defaultValue: 'Permanently deletes all FAILED, ERROR and ABORTED job records. Successful and running jobs are not affected.' }),
                    confirmLabel: t('settings.clearFailedJobsConfirmLabel', { defaultValue: 'Clear Failed' }),
                    onConfirm: () => {
                      iacApi.clearFailedJobs()
                        .then((r) => toast(t('settings.clearFailedJobsOk', { defaultValue: '{{count}} failed job(s) cleared.', count: r.deleted })))
                        .catch((e) => toast(e instanceof Error ? e.message : t('settings.clearFailedJobsError', { defaultValue: 'Löschen fehlgeschlagen' }), 'err'))
                    },
                  })}
                />
              </div>

              <div style={{ borderTop: '1px solid var(--lx-border-soft)', paddingTop: '1rem' }}>
                <div style={{ fontSize: '0.78rem', fontWeight: 600, color: 'var(--lx-state-down)', marginBottom: 4 }}>
                  {t('settings.clearStatsTitle', { defaultValue: 'Clear Statistics' })}
                </div>
                <div style={{ fontSize: '0.66rem', color: 'var(--lx-text-muted)', marginBottom: 8 }}>
                  {t('settings.clearStatsDesc', { defaultValue: 'Deletes all finished job records from the database. Running jobs are preserved. This resets the Overview KPIs and charts.' })}
                </div>
                <Button
                  label={t('settings.clearStatsBtn', { defaultValue: 'Clear Stats' })}
                  icon="delete_sweep"
                  variant="danger"
                  onClick={() => confirm({
                    title: t('settings.clearStatsConfirmTitle', { defaultValue: 'Clear all statistics?' }),
                    body: t('settings.clearStatsConfirmBody', { defaultValue: 'This permanently deletes all finished job records. Running jobs are kept. The Overview KPIs and charts will reset to zero.' }),
                    confirmLabel: t('settings.clearStatsConfirmLabel', { defaultValue: 'Clear' }),
                    onConfirm: () => {
                      iacApi.clearStats()
                        .then((r) => toast(t('settings.clearStatsOk', { defaultValue: '{{count}} job record(s) cleared.', count: r.deleted })))
                        .catch((e) => toast(e instanceof Error ? e.message : t('settings.clearStatsError', { defaultValue: 'Löschen fehlgeschlagen' }), 'err'))
                    },
                  })}
                />
              </div>
            </div>
          </SectionCard>
        </div>
      )}
    </div>
  )
}

// ─── Root ────────────────────────────────────────────────────────────────────

type TabId = 'overview' | 'active' | 'provision' | 'catalog' | 'assignments' | 'history' | 'maintenance'

const VIEW_LABELS: Record<TabId, string> = {
  overview: 'Overview', active: 'Active Pipelines', provision: 'Provision',
  catalog: 'Service Catalog', assignments: 'Topology', history: 'History', maintenance: 'Maintenance',
}

// ─── Nav tile (Overview → sub-view entry point) ───────────────────────────────

function NavTile({ icon, label, value, sub, accent, onClick, badge }: {
  icon: string; label: string; value: React.ReactNode; sub?: string
  accent?: string; onClick: () => void; badge?: React.ReactNode
}) {
  return (
    <button className="iac-nav-tile lx-card" onClick={onClick} style={{
      display: 'flex', flexDirection: 'column', gap: 6,
      padding: '1rem', width: '100%', textAlign: 'left', cursor: 'pointer',
      borderRadius: 'var(--lx-radius-md)',
      transition: 'border-color var(--lx-transition-fast) var(--lx-ease), background var(--lx-transition-fast) var(--lx-ease)',
    }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 7 }}>
        <span className="material-icons" style={{ fontSize: 14, color: accent ?? 'var(--lx-accent)', flexShrink: 0 }}>{icon}</span>
        <span style={{ fontSize: '0.65rem', fontWeight: 700, textTransform: 'uppercase', letterSpacing: '0.1em', color: 'var(--lx-text-muted)' }}>{label}</span>
        {badge}
        <span className="iac-nav-tile-arrow material-icons" style={{
          marginLeft: 'auto', fontSize: 13, color: 'var(--lx-text-muted)', opacity: 0.3,
          transition: 'opacity var(--lx-transition-fast) var(--lx-ease), transform var(--lx-transition-fast) var(--lx-ease)',
        }}>arrow_forward</span>
      </div>
      <div style={{ fontSize: '1.25rem', fontWeight: 800, color: accent ?? 'var(--lx-text)', lineHeight: 1.1 }}>{value}</div>
      {sub && <div style={{ fontSize: '0.67rem', color: 'var(--lx-text-muted)', lineHeight: 1.4 }}>{sub}</div>}
    </button>
  )
}

// ─── View header (breadcrumb back to overview in sub-views) ───────────────────

function ViewHeader({ tab, onBack }: { tab: TabId; onBack: () => void }) {
  const { t } = useTranslation('iac')
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: '1.25rem' }}>
      <button onClick={onBack} style={{
        display: 'inline-flex', alignItems: 'center', gap: 4, cursor: 'pointer',
        background: 'none', border: 'none', padding: 0,
        fontSize: '0.72rem', color: 'var(--lx-text-muted)',
      }}>
        <span className="material-icons" style={{ fontSize: 14 }}>arrow_back</span>
        {t('views.overview', { defaultValue: 'Overview' })}
      </button>
      <span style={{ color: 'var(--lx-border-soft)', fontSize: '0.8rem' }}>/</span>
      <span style={{ fontSize: '0.8rem', fontWeight: 700, color: 'var(--lx-text)' }}>{t(`views.${tab}`, { defaultValue: VIEW_LABELS[tab] })}</span>
    </div>
  )
}

// ─── Pending infra plan banner (review-and-approve) ───────────────────────────

function PendingPlanBanner({ statsTick, isRunning, confirm, toast, onLogs }: {
  statsTick: number; isRunning: boolean; confirm: ConfirmFn; toast: ToastFn
  onLogs: (id: number) => void
}) {
  const { t } = useTranslation('iac')
  const [plan, setPlan] = useState<PendingPlanResponse | null>(null)

  useEffect(() => {
    let cancelled = false
    iacApi.pendingPlan()
      .then((p) => { if (!cancelled) setPlan(p) })
      .catch(() => { /* banner is best-effort; never block the dashboard */ })
    return () => { cancelled = true }
  }, [statsTick])

  if (!plan?.pending) return null
  const envs = Object.entries(plan.envs || {})
  const amber = 'var(--lx-warning)'

  function applyNow() {
    confirm({
      title: t('pendingPlan.applyConfirmTitle', { defaultValue: 'Apply the reviewed plan?' }),
      body: t('pendingPlan.applyConfirmBody', { defaultValue: 'This runs `tofu apply` across every environment with pending changes. New hosts are bootstrapped and rolled out automatically afterwards.' }),
      confirmLabel: t('pendingPlan.applyConfirmLabel', { defaultValue: 'Apply Plan' }),
      onConfirm: () => {
        iacApi.applyPendingPlan()
          .then((r) => toast(r.message ?? t('pendingPlan.applyQueued', { defaultValue: 'Approved — infrastructure deploy queued.' })))
          .catch((e) => toast(e instanceof Error ? e.message : t('pendingPlan.applyError', { defaultValue: 'Apply fehlgeschlagen' }), 'err'))
      },
    })
  }
  function dismiss() {
    iacApi.dismissPendingPlan()
      .then(() => { setPlan({ pending: false }); toast(t('pendingPlan.dismissed', { defaultValue: 'Pending plan dismissed.' })) })
      .catch((e) => toast(e instanceof Error ? e.message : t('pendingPlan.dismissError', { defaultValue: 'Verwerfen fehlgeschlagen' }), 'err'))
  }

  return (
    <div className="lx-card" style={{
      border: `1px solid color-mix(in srgb, ${amber} 45%, transparent)`,
      borderLeft: `3px solid ${amber}`,
      borderRadius: 'var(--lx-radius-md)', padding: '0.85rem 1rem', marginBottom: '1.25rem',
    }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
        <span className="material-icons" style={{ fontSize: 18, color: amber }}>pending_actions</span>
        <span style={{ fontSize: '0.82rem', fontWeight: 700, color: 'var(--lx-text)' }}>
          {t('pendingPlan.title', { defaultValue: 'Infrastructure plan awaiting approval' })}
        </span>
        <span style={{ fontSize: '0.64rem', color: 'var(--lx-text-muted)' }}>
          {plan.planned_at ? new Date(plan.planned_at).toLocaleString() : ''}
          {plan.job_id ? ` · Job #${plan.job_id}` : ''}
        </span>
        <div style={{ marginLeft: 'auto', display: 'flex', gap: 8, flexWrap: 'wrap' }}>
          {typeof plan.job_id === 'number' && (
            <Button label={t('pendingPlan.reviewLogs', { defaultValue: 'Review Logs' })} icon="plagiarism" onClick={() => onLogs(plan.job_id as number)} />
          )}
          <Button label={t('pendingPlan.dismiss', { defaultValue: 'Dismiss' })} icon="close" onClick={dismiss} />
          <Button label={t('pendingPlan.apply', { defaultValue: 'Apply Plan' })} icon="rocket_launch" variant="danger" disabled={isRunning || plan.approvable === false} onClick={applyNow}
            title={plan.approvable === false
              ? t('pendingPlan.notApprovable', { defaultValue: 'This plan was recorded without the iac-controller commit — run Check Env again, then approve the new plan.' })
              : isRunning ? t('pendingPlan.busy', { defaultValue: 'A pipeline is running' }) : t('pendingPlan.applyTitle', { defaultValue: 'Approve and apply exactly this plan (it is refused if the controller or the plan changed since)' })} />
        </div>
      </div>
      <div style={{ display: 'grid', gap: 4, marginTop: 8 }}>
        {envs.map(([env, info]) => (
          <div key={env} style={{ display: 'flex', alignItems: 'baseline', gap: 8, flexWrap: 'wrap', fontSize: '0.7rem' }}>
            <span style={{ fontFamily: 'var(--lx-font-mono)', fontWeight: 700, color: amber }}>{env}</span>
            <span style={{ color: 'var(--lx-text-muted)' }}>{info.summary}</span>
            {info.hosts_to_create.length > 0 && (
              <span style={{ color: 'var(--lx-state-up)' }}>
                {t('pendingPlan.newHosts', { defaultValue: '+ new: {{hosts}}', hosts: info.hosts_to_create.join(', ') })}
              </span>
            )}
            {info.hosts_to_destroy.length > 0 && (
              <span style={{ color: 'var(--lx-state-down)' }}>
                {t('pendingPlan.destroyHosts', { defaultValue: '− destroy: {{hosts}}', hosts: info.hosts_to_destroy.join(', ') })}
              </span>
            )}
          </div>
        ))}
      </div>
    </div>
  )
}

function Dashboard() {
  const { t } = useTranslation('iac')
  const { snapshot, connected, error } = useJobsSSE()
  const [tab, setTab] = useState<TabId>('overview')
  const [logJob, setLogJob] = useState<number | null>(null)
  const [confirmOpts, setConfirmOpts] = useState<ConfirmOpts | null>(null)
  const [toastMsg, setToastMsg] = useState<{ msg: string; kind: 'ok' | 'err' } | null>(null)

  const confirm: ConfirmFn = useCallback((opts) => setConfirmOpts(opts), [])
  const toast: ToastFn = useCallback((msg, kind = 'ok') => {
    setToastMsg({ msg, kind })
    setTimeout(() => setToastMsg(null), 4000)
  }, [])

  const jobs = snapshot?.jobs ?? []
  const isRunning = snapshot?.is_running ?? false
  const scheduled = snapshot?.scheduled ?? 0

  const [statsTick, setStatsTick] = useState(0)
  useEffect(() => {
    const t = setInterval(() => setStatsTick((n) => n + 1), 8000)
    return () => clearInterval(t)
  }, [])
  useEffect(() => { setStatsTick((n) => n + 1) }, [snapshot?.ts])

  const runnersByJob = useMemo(() => {
    const map: Record<number, [string, RunnerTask][]> = {}
    const active = snapshot?.active_tasks ?? {}
    for (const [name, data] of Object.entries(active)) {
      const jid = typeof data?.job_id === 'number' ? data.job_id : undefined
      if (jid === undefined) continue
      ;(map[jid] ||= []).push([name, data])
    }
    return map
  }, [snapshot])

  const runningCount = jobs.filter((j) => RUNNING_STATES.has((j.status || '').toUpperCase())).length

  function abort() {
    confirm({
      title: t('dashboard.abortConfirmTitle', { defaultValue: 'Abort running execution?' }),
      body: t('dashboard.abortConfirmBody', { defaultValue: 'This kills the runner containers and marks all RUNNING jobs as ABORTED. In-flight infrastructure changes may be left partially applied.' }),
      confirmLabel: t('dashboard.abortConfirmLabel', { defaultValue: 'Abort' }),
      onConfirm: () => {
        iacApi.abort()
          .then((r) => {
            toast(t('dashboard.aborted', { defaultValue: 'Execution aborted ({{count}} job(s)).', count: (r.aborted_jobs as number[] | undefined)?.length ?? 0 }))
            // Docker on the runner did not answer: these jobs are NOT stopped yet (the runner retries).
            const unstopped = (r.unstopped_jobs as number[] | undefined) ?? []
            if (unstopped.length) {
              toast(t('dashboard.abortUnstopped', {
                defaultValue: 'Docker on the runner did not answer: the containers of {{jobs}} could not be stopped yet. The abort is retried; until then these jobs stay RUNNING.',
                jobs: unstopped.map((j) => `#${j}`).join(', '),
              }), 'err')
            }
          })
          .catch((e) => toast(e instanceof Error ? e.message : t('dashboard.abortError', { defaultValue: 'Abort fehlgeschlagen' }), 'err'))
      },
    })
  }

  function goSettings() {
    const p = window.location.pathname.replace(/\/+$/, '')
    const target = p.endsWith('/iac') ? `${p}/settings` : `${p}/iac/settings`
    spaNavigate(target)
  }

  return (
    <div className="iac-page" style={{ maxWidth: 1100, margin: '0 auto', padding: '1.5rem 1.5rem 3rem' }}>
      {/* Minimal top bar — just live indicator + abort */}
      <div className="iac-topbar" style={{ display: 'flex', alignItems: 'center', gap: '0.75rem', marginBottom: '1.5rem', flexWrap: 'wrap' }}>
        <span style={{ fontSize: '0.65rem', fontWeight: 700, textTransform: 'uppercase', letterSpacing: '0.1em', color: 'var(--lx-text-muted)' }}>
          {t('dashboard.title', { defaultValue: 'IaC Orchestrator' })}
        </span>
        <span title={connected ? t('status.liveConnected', { defaultValue: 'Live connected' }) : t('status.disconnected', { defaultValue: 'Disconnected' })} style={{
          marginLeft: 'auto', display: 'inline-flex', alignItems: 'center', gap: 5,
          fontSize: '0.65rem', color: connected ? 'var(--lx-state-up)' : 'var(--lx-state-down)',
        }}>
          <span style={{ width: 6, height: 6, borderRadius: '50%', background: connected ? 'var(--lx-state-up)' : 'var(--lx-state-down)' }} />
          {connected ? t('status.live', { defaultValue: 'LIVE' }) : t('status.offline', { defaultValue: 'OFFLINE' })}
        </span>
        <Button label={t('dashboard.abort', { defaultValue: 'Abort' })} icon="stop_circle" variant="danger" disabled={!isRunning} onClick={abort}
          title={isRunning ? t('dashboard.abortRunningTitle', { defaultValue: 'Abort the running execution' }) : t('dashboard.noActiveJob', { defaultValue: 'No active job' })} />
        <Button label={t('dashboard.settings', { defaultValue: 'Settings' })} icon="settings" onClick={goSettings} />
      </div>

      {error && <ErrorBox msg={error} />}

      {/* Jobs only queue while no runner executes them — say so instead of showing "running 0 %". */}
      {snapshot && snapshot.runner_online === false && snapshot.runner_state !== 'unknown' && (
        <ErrorBox msg={snapshot.runner_state === 'restarting'
          ? t('dashboard.runnerRestarting', { defaultValue: 'The runner instance is restarting — queued pipelines start when it is back.' })
          : t('dashboard.noRunner', { defaultValue: 'No runner instance online — pipelines are queued, not executed.' })} />
      )}
      <PendingPlanBanner statsTick={statsTick} isRunning={isRunning} confirm={confirm} toast={toast} onLogs={setLogJob} />

      {tab !== 'overview' && <ViewHeader tab={tab} onBack={() => setTab('overview')} />}

      {tab === 'overview'    && <Overview statsTick={statsTick} isRunning={isRunning} jobs={jobs} runningCount={runningCount} scheduled={scheduled} onNavigate={setTab} />}
      {tab === 'active'      && <ActivePipelines jobs={jobs} runnersByJob={runnersByJob} onLogs={setLogJob} scheduled={scheduled} onMaintenance={() => setTab('maintenance')} />}
      {tab === 'provision'   && <Provision confirm={confirm} toast={toast} isRunning={isRunning} statsTick={statsTick} />}
      {tab === 'catalog'     && <ServiceCatalog confirm={confirm} toast={toast} onLogs={setLogJob} />}
      {tab === 'assignments' && <Assignments confirm={confirm} toast={toast} isRunning={isRunning} />}
      {tab === 'history'     && <History jobs={jobs} onLogs={setLogJob} />}
      {tab === 'maintenance' && <Maintenance confirm={confirm} toast={toast} statsTick={statsTick} onLogs={setLogJob} />}

      {logJob !== null && <LogViewer jobId={logJob} onClose={() => setLogJob(null)} />}
      {confirmOpts && <ConfirmDialog opts={confirmOpts} onClose={() => setConfirmOpts(null)} />}
      {toastMsg && (
        <div style={{
          position: 'fixed', bottom: 24, left: '50%', transform: 'translateX(-50%)', zIndex: 1200,
          padding: '0.6rem 1.1rem', borderRadius: 'var(--lx-radius-md)', fontSize: '0.8rem', fontWeight: 600,
          color: toastMsg.kind === 'err' ? 'var(--lx-state-down)' : 'var(--lx-state-up)',
          background: 'var(--lx-elevated-glass, var(--lx-elevated))',
          border: `1px solid color-mix(in srgb, ${toastMsg.kind === 'err' ? 'var(--lx-state-down)' : 'var(--lx-state-up)'} 40%, transparent)`,
          boxShadow: 'var(--lx-glow)',
        }}>{toastMsg.msg}</div>
      )}
    </div>
  )
}

// Settings page needs its own confirm/toast surface (it is a separate route mount).
function SettingsRoot() {
  const [confirmOpts, setConfirmOpts] = useState<ConfirmOpts | null>(null)
  const [toastMsg, setToastMsg] = useState<{ msg: string; kind: 'ok' | 'err' } | null>(null)
  const confirm: ConfirmFn = useCallback((opts) => setConfirmOpts(opts), [])
  const toast: ToastFn = useCallback((msg, kind = 'ok') => {
    setToastMsg({ msg, kind })
    setTimeout(() => setToastMsg(null), 4000)
  }, [])
  return (
    <>
      <SettingsPage confirm={confirm} toast={toast} />
      {confirmOpts && <ConfirmDialog opts={confirmOpts} onClose={() => setConfirmOpts(null)} />}
      {toastMsg && (
        <div style={{
          position: 'fixed', bottom: 24, left: '50%', transform: 'translateX(-50%)', zIndex: 1200,
          padding: '0.6rem 1.1rem', borderRadius: 'var(--lx-radius-md)', fontSize: '0.8rem', fontWeight: 600,
          color: toastMsg.kind === 'err' ? 'var(--lx-state-down)' : 'var(--lx-state-up)',
          background: 'var(--lx-elevated-glass, var(--lx-elevated))',
          border: `1px solid color-mix(in srgb, ${toastMsg.kind === 'err' ? 'var(--lx-state-down)' : 'var(--lx-state-up)'} 40%, transparent)`,
          boxShadow: 'var(--lx-glow)',
        }}>{toastMsg.msg}</div>
      )}
    </>
  )
}

// Mobile responsiveness for the inline-styled bundle. Media queries can't live in
// inline styles, so we inject a small stylesheet whose rules override the inline
// styles via !important (a CSS !important declaration beats an inline style without
// it). Targets the history views + modal overlays on narrow screens.
const RESPONSIVE_CSS = `
.iac-nav-tile:hover {
  border-color: var(--lx-accent) !important;
  background: color-mix(in srgb, var(--lx-accent) 5%, var(--lx-surface)) !important;
}
.iac-nav-tile:hover .iac-nav-tile-arrow {
  opacity: 0.8 !important;
  transform: translateX(3px) !important;
}
@media (max-width: 640px) {
  /* Tall modals (logs / generic) dock to the top so the content area gets the
     height; the short confirm/approval dialog stays vertically centred. */
  .iac-modal-overlay { padding: 0.6rem !important; align-items: flex-start !important; }
  .iac-modal-overlay > div { max-height: 92vh !important; }
  .iac-confirm-overlay { align-items: center !important; padding: 1rem !important; }

  /* Page gutters: tighter so cards aren't cramped on a phone. */
  .iac-page { padding: 1rem 0.85rem 2.5rem !important; }

  /* Top bar wraps instead of squeezing the live indicator + buttons. */
  .iac-topbar { row-gap: 0.5rem !important; }

  /* View headers stack: title on top, search/actions full-width below. */
  .iac-view-header { flex-direction: column !important; align-items: stretch !important; gap: 0.6rem !important; }
  .iac-view-header .iac-header-actions { width: 100% !important; }
  .iac-search { width: 100% !important; min-width: 0 !important; flex: 1 1 100% !important; }

  /* History rows reflow; drop the inline progress bar to save width. */
  .iac-hist-row { flex-wrap: wrap !important; row-gap: 0.3rem !important; }
  .iac-hist-progress { display: none !important; }

  /* Every multi-column card grid collapses to a single centred column so a
     lone card fills the row instead of hugging the left edge. */
  .iac-card-grid { grid-template-columns: 1fr !important; }

  /* Credential add row stacks (name / secret / button on their own lines). */
  .iac-cred-add { grid-template-columns: 1fr !important; }
}
`

function ResponsiveStyles() {
  return <style>{RESPONSIVE_CSS}</style>
}

export default function PluginApp() {
  const isSettings = window.location.pathname.endsWith('/settings')
  return (
    <>
      <ResponsiveStyles />
      {isSettings ? <SettingsRoot /> : <Dashboard />}
    </>
  )
}
