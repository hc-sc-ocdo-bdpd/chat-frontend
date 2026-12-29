import { useState } from 'react'
import {
  Brain,
  Check,
  ChevronDown,
  Clock3,
  Globe,
  Monitor,
  Moon,
  Sun,
  TriangleAlert,
} from 'lucide-react'
import { api, cap, save, type Home, type Model, type Options } from './api'
import { Dialog, Popover, Toggle } from './shared'

const effortText: Record<string, string> = {
  auto: 'Model decides',
  none: 'Skip reasoning',
  low: 'Quick tasks',
  medium: 'Balanced',
  high: 'Harder problems',
  xhigh: 'Deep analysis',
  max: 'Most thorough',
}

export function Effort({
  model: m,
  options: o,
  change,
}: {
  model: Model
  options: Options
  change: (o: Partial<Options>) => void
}) {
  if (!m.efforts.length && !m.persistent) return null
  return (
    <Popover
      className={'tool reason ' + (o.persistent ? 'selected' : '')}
      above
      width={290}
      label="Reasoning effort"
      trigger={
        <>
          {o.persistent ? <Clock3 /> : <Brain />}
          {o.persistent ? 'Persistent' : cap(o.effort)}
          <ChevronDown size={13} />
        </>
      }
    >
      {(close) => (
        <>
          <div className="pop-label">Reasoning effort</div>
          {['auto', ...m.efforts].map((e) => (
            <button
              key={e}
              onClick={() => {
                change({ effort: e, persistent: false, pro: o.pro && e !== 'none' })
                close()
              }}
            >
              <span className="description effort-row">
                {cap(e)}
                <small>{effortText[e]}</small>
              </span>
              {!o.persistent && o.effort === e && <Check className="accent" />}
            </button>
          ))}
          {m.persistent && (
            <>
              <hr />
              <button
                onClick={() => {
                  change({ persistent: !o.persistent, pro: false })
                  close()
                }}
              >
                <Clock3 className="accent" />
                <span className="description">
                  Persistent
                  <small>
                    Next message only · up to 24 hours
                    <br />
                    May use substantially more tokens
                  </small>
                </span>
                {o.persistent && <Check className="accent" />}
              </button>
            </>
          )}
        </>
      )}
    </Popover>
  )
}
export function ModelPicker({
  models,
  current,
  select,
}: {
  models: Model[]
  current: Model
  select: (m: Model) => void
}) {
  return (
    <Popover
      label="Choose model"
      className="model-button"
      width={295}
      trigger={
        <>
          <span>{current.label}</span>
          <ChevronDown />
        </>
      }
    >
      {(close) => (
        <>
          <div className="pop-label">Models</div>
          {models.map((m) => (
            <button
              key={m.id}
              onClick={() => {
                select(m)
                close()
              }}
            >
              <span className="description">
                {m.label}
                <small>
                  {m.family === 'basic'
                    ? 'Basic profile'
                    : m.family === m.id
                      ? m.id
                      : m.family + ' · ' + m.id}
                </small>
              </span>
              {current.id === m.id && <Check className="accent" />}
            </button>
          ))}
        </>
      )}
    </Popover>
  )
}
export function ResponseSettings({
  model: m,
  options,
  change,
  close,
  mapped,
}: {
  mapped: (model: Model) => void
  model: Model
  options: Options
  change: (options: Options) => void
  close: () => void
}) {
  const [o, set] = useState(options)
  const [profile, setProfile] = useState(m.family)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function commit() {
    if (profile !== m.family) {
      setBusy(true)
      try {
        mapped(await api<Model>('profile', 'POST', { model: m.id, family: profile }))
      } catch (e) {
        setError((e as Error).message)
        setBusy(false)
        return
      }
    } else change(o)
    close()
  }
  function update(p: Partial<Options>) {
    set({ ...o, ...p })
  }
  return (
    <Dialog title="Response settings" close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault()
          void commit()
        }}
      >
        <div className="muted-block">
          <b>{m.label}</b>
          <small>
            {m.family === 'basic'
              ? 'Basic profile'
              : m.family + ' · Preferences saved for this deployment'}
          </small>
        </div>
        {m.profiles.length > 0 && (
          <label className="field">
            Underlying model
            <select
              aria-label="Underlying model"
              value={profile}
              onChange={(e) => setProfile(e.target.value)}
            >
              {m.profiles.map((id) => (
                <option value={id} key={id}>
                  {id === 'basic' ? 'Basic · provider defaults' : id}
                </option>
              ))}
            </select>
            <small>
              Match the model shown in Foundry for {m.id}. The deployment name stays the same.
            </small>
          </label>
        )}
        {profile === m.family && (
          <>
            {m.verbosity.length > 0 && (
              <label className="setting">
                Verbosity
                <select value={o.verbosity} onChange={(e) => update({ verbosity: e.target.value })}>
                  {['auto', ...m.verbosity].map((v) => (
                    <option key={v} value={v}>
                      {cap(v)}
                    </option>
                  ))}
                </select>
              </label>
            )}
            {m.limit && (
              <label className="setting">
                <span>
                  Output token limit<small>Includes reasoning · up to {m.limit.toLocaleString()}</small>
                </span>
                <input
                  type="number"
                  min="16"
                  max={m.limit}
                  value={o.limit ?? ''}
                  placeholder="Default"
                  onChange={(e) => update({ limit: e.target.value ? Number(e.target.value) : null })}
                />
              </label>
            )}
            {m.code && (
              <div className="setting">
                <span>
                  Code Interpreter
                  <small>
                    Allow Python for data analysis and file creation. Azure may charge for sessions.
                  </small>
                </span>
                <Toggle label="Code Interpreter" value={o.code} set={(code) => update({ code })} />
              </div>
            )}
            {m.pro && (
              <div className="setting">
                <span>
                  Pro mode<small>Next message only. Uses more tokens and takes longer.</small>
                </span>
                <Toggle
                  label="Pro mode"
                  value={o.pro}
                  set={(pro) =>
                    update({ pro, effort: pro && o.effort === 'none' ? 'medium' : o.effort })
                  }
                />
              </div>
            )}
            {m.search && (
              <div className="setting">
                <span>
                  Web search<small>Next message only. Search queries may go to Bing.</small>
                </span>
                <Toggle label="Web search" value={o.search} set={(search) => update({ search })} />
              </div>
            )}
          </>
        )}
        {error && <p className="error">{error}</p>}
        <div className="buttons">
          <button
            className="plain"
            type="button"
            onClick={() => {
              setProfile(m.family)
              set(m.defaults)
            }}
          >
            Restore defaults
          </button>
          <button className="primary" disabled={busy}>
            {profile === m.family ? 'Done' : 'Save profile'}
          </button>
        </div>
      </form>
    </Dialog>
  )
}
export function AppSettings({
  home,
  theme,
  onTheme,
  close,
}: {
  home: Home
  theme: string
  onTheme: (theme: string) => void
  close: () => void
}) {
  return (
    <Dialog title="Settings" close={close}>
      <div className="setting">
        Appearance
        <div className="segmented">
          {[
            ['system', Monitor],
            ['light', Sun],
            ['dark', Moon],
          ].map(([key, Symbol]) => (
            <button
              key={String(key)}
              className={key === theme ? 'on' : ''}
              title={cap(String(key))}
              aria-label={cap(String(key))}
              onClick={() => {
                save('theme', key)
                onTheme(String(key))
              }}
            >
              <Symbol />
            </button>
          ))}
        </div>
      </div>
      <div className="setting">
        <span>
          Microsoft Foundry
          <small>
            {home.models.length} configured deployment{home.models.length !== 1 ? 's' : ''} · OpenAI
            Responses API
          </small>
        </span>
        <Globe />
      </div>
      {home.issues.map((msg) => (
        <p key={msg} className="error">
          {msg}
        </p>
      ))}
      <div className="setting">
        <span>
          Local storage
          <small>
            Chats and files live in your Docker data folder. Drafts and preferences stay in this browser.
            Messages and included files are sent to Foundry. Background requests use stored responses.
          </small>
        </span>
      </div>
      <div className="setting">
        <span>
          Keyboard shortcuts
          <small>
            Enter to send · Shift + Enter for a new line
            <br />
            Ctrl / ⌘ K to search · Ctrl / ⌘ Shift O for a new chat
          </small>
        </span>
      </div>
    </Dialog>
  )
}
export function Setup({ issues }: { issues: string[] }) {
  return (
    <div className="setup">
      <img src="/mark.svg" width="44" alt="" />
      <h1>Connect to Foundry</h1>
      <p>
        Set your resource URL, API key and deployment name in the <code>.env</code> file beside{' '}
        <code>docker-compose.yml</code>.
      </p>
      {issues.map((i) => (
        <div className="warning" key={i}>
          <TriangleAlert />
          {i}
        </div>
      ))}
      <p>
        Run <code>docker compose up -d</code> to apply the settings, then refresh this page.
      </p>
      <button className="primary" onClick={() => location.reload()}>
        Refresh
      </button>
    </div>
  )
}
