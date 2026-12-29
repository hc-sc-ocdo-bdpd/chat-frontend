export interface Options {
  effort: string
  verbosity: string
  code: boolean
  search: boolean
  persistent: boolean
  pro: boolean
  limit: number | null
}
export interface Model {
  id: string
  family: string
  profiles: string[]
  label: string
  efforts: string[]
  verbosity: string[]
  limit: number | null
  search: boolean
  code: boolean
  persistent: boolean
  pro: boolean
  defaults: Options
}
export interface Saved {
  id: string
  name: string
  created: number
  size: number
  status: 'ready' | 'saving' | 'failed'
  kind: 'project' | 'input' | 'output'
  project: string | null
  chat: string | null
  turn: string | null
  error: string | null
  active: number
}
export interface Project {
  name: string
  instructions: string
  model: string | null
  id: string
  files: Saved[]
}
export interface Conversation {
  id: string
  title: string
  model: string
  project: string | null
  updated: number
  pinned: number
  unread: number
  running?: string
}
export interface Turn {
  id: string
  model: string
  prompt: string
  answer: string
  state: string
  started: number
  ended: number | null
  stage: string
  summary: string
  deadline: string | null
  refs: { url: string; title: string }[]
  options: Options
  error: string | null
  inputs: string[]
  recoverable: boolean
  usage: {
    input_tokens: number
    output_tokens: number
    output_tokens_details?: { reasoning_tokens: number }
  } | null
}
export interface Chat extends Conversation {
  turns: Turn[]
  files: Saved[]
}
export interface Home {
  projects: Project[]
  chats: Conversation[]
  models: Model[]
  issues: string[]
  maxUpload: number
}
export const active = (t: Turn) => ['preparing', 'submitting', 'running', 'cancelling'].includes(t.state)
export const cap = (s: string) =>
  s === 'xhigh' ? 'Extra high' : s === 'auto' ? 'Default' : s[0]?.toUpperCase() + s.slice(1)
export async function api<T = void>(
  path: string,
  method = 'GET',
  data?: unknown,
  signal?: AbortSignal,
): Promise<T> {
  const r = await fetch('/api/' + path, {
    method,
    cache: 'no-store',
    headers: { 'Content-Type': 'application/json', 'X-Chat': '1' },
    body: JSON.stringify(data),
    signal,
  })
  if (!r.ok) {
    const info = await r.json().catch(() => null)
    throw new Error(
      typeof info?.detail === 'string'
        ? info.detail
        : info?.detail?.[0]?.msg || 'Request failed (' + r.status + ').',
    )
  }
  return r.json()
}
export function read<T>(key: string, backup: T): T {
  try {
    return JSON.parse(localStorage.getItem('chat2:' + key) ?? 'null') ?? backup
  } catch {
    return backup
  }
}
export function save(key: string, value: unknown) {
  try {
    if (value === null) localStorage.removeItem('chat2:' + key)
    else localStorage.setItem('chat2:' + key, JSON.stringify(value))
  } catch {
    /* storage can be unavailable in private windows */
  }
}
export function id() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (x) =>
    x.toString(16).padStart(2, '0'),
  ).join('')
}
export function preferences(model: Model) {
  const d = model.defaults,
    p = read<Options>(model.id + ':' + model.family + ':prefs', d)
  return {
    ...d,
    effort: [...model.efforts, 'auto'].includes(p.effort) ? p.effort : d.effort,
    verbosity: [...model.verbosity, 'auto'].includes(p.verbosity) ? p.verbosity : d.verbosity,
    code: model.code && p.code,
    limit:
      p.limit && model.limit && p.limit <= model.limit ? p.limit : p.limit === null ? null : d.limit,
  }
}
export function size(bytes: number) {
  if (bytes < 1024) return bytes + ' B'
  if (bytes < 1048576) return Math.ceil(bytes / 1024) + ' KB'
  return (bytes / 1048576).toFixed(1) + ' MB'
}
export function downloadText(name: string, text: string) {
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([text], { type: 'text/markdown;charset=utf-8' }))
  link.download = name
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}
