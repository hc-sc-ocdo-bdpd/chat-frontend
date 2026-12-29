import {
  Component,
  type ReactNode,
  lazy,
  memo,
  Suspense,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from 'react'
import {
  ArrowDown,
  ChevronDown,
  Clock3,
  Download,
  Globe,
  Info,
  LoaderCircle,
  Pencil,
  RotateCw,
} from 'lucide-react'
import { active, api, cap, type Chat, type Model, type Saved, type Turn } from './api'
import { FileCard } from './Files'
import { CopyButton, Icon, Popover } from './shared'

const Markdown = lazy(() => import('./Markdown'))
function duration(seconds: number) {
  const n = Math.max(0, Math.floor(seconds))
  return n < 60
    ? n + 's'
    : n < 3600
      ? Math.floor(n / 60) + 'm ' + (n % 60) + 's'
      : Math.floor(n / 3600) + 'h ' + Math.floor((n % 3600) / 60) + 'm'
}
function Progress({ t, offline }: { t: Turn; offline: boolean }) {
  const [now, time] = useState(Date.now())
  useEffect(() => {
    const i = setInterval(() => time(Date.now()), 1000)
    return () => clearInterval(i)
  }, [])
  return (
    <div className="progress" role="status">
      <LoaderCircle className="spin" />
      {offline ? 'Reconnecting' : t.stage || 'Working'} <span>· {duration(now / 1000 - t.started)}</span>
      {t.deadline && <span>Deadline {new Date(t.deadline).toLocaleString()}</span>}
    </div>
  )
}
function References({ refs }: { refs: Turn['refs'] }) {
  const list = [...new Map(refs.map((r) => [r.url, r])).values()]
  return (
    list.length > 0 && (
      <details className="sources">
        <summary>
          <Globe />
          {list.length} source{list.length === 1 ? '' : 's'}
          <ChevronDown />
        </summary>
        {list.map((r) => (
          <a key={r.url} target="_blank" href={r.url} rel="noreferrer">
            {r.title}
          </a>
        ))}
      </details>
    )
  )
}
class SafeMarkdown extends Component<{ children: ReactNode; value: string }, { failed: boolean }> {
  state = { failed: false }
  static getDerivedStateFromError() {
    return { failed: true }
  }
  render() {
    return this.state.failed ? <div className="pre-wrap">{this.props.value}</div> : this.props.children
  }
}
const Body = memo(
  function Body({ t, files }: { t: Turn; files: Saved[] }) {
    const loading = <div className="pre-wrap">{t.answer}</div>
    return (
      <SafeMarkdown value={t.answer}>
        <Suspense fallback={loading}>
          <Markdown
            value={t.answer}
            files={files.filter((f) => f.turn === t.id && f.kind === 'output')}
          />
        </Suspense>
      </SafeMarkdown>
    )
  },
  (a, b) => a.t.id === b.t.id && a.t.answer === b.t.answer && a.files === b.files,
)
export function Messages({
  chat,
  models,
  refresh,
  edit,
  offline,
  error,
}: {
  chat: Chat
  models: Model[]
  refresh: () => void
  edit: (t: Turn) => void
  offline: boolean
  error: (message: string) => void
}) {
  const scroll = useRef<HTMLDivElement>(null),
    inner = useRef<HTMLDivElement>(null)
  const follow = useRef(true)
  const [away, setAway] = useState(false)
  const jump = () => {
    if (scroll.current) scroll.current.scrollTop = scroll.current.scrollHeight
    follow.current = true
    setAway(false)
  }
  useLayoutEffect(() => {
    const ro = new ResizeObserver(() => {
      if (follow.current) jump()
    })
    ro.observe(inner.current!)
    ro.observe(scroll.current!)
    jump()
    return () => ro.disconnect()
  }, [chat.id, chat.turns.length])
  function check(id: string, action: string) {
    api('turns/' + id + '/' + action, 'POST')
      .then(refresh)
      .catch((e) => error(e.message))
  }
  return (
    <div className="history">
      <div
        className="scroll"
        ref={scroll}
        onScroll={(e) => {
          const el = e.currentTarget
          follow.current = el.scrollHeight - el.scrollTop - el.clientHeight < 75
          setAway(!follow.current)
        }}
      >
        <div className="thread measure" ref={inner}>
          {chat.turns.map((t) => {
            const running = active(t),
              outputs = chat.files.filter((f) => f.turn === t.id && f.kind === 'output')
            const inputs = chat.files.filter((f) => t.inputs.includes(f.id))
            const model = models.find((m) => m.id === t.model)
            return (
              <section className="turn" key={t.id}>
                <div className="user">
                  {inputs.length > 0 && (
                    <div className="chips">
                      {inputs.map((f) => (
                        <FileCard key={f.id} file={f} refresh={refresh} />
                      ))}
                    </div>
                  )}
                  {t.prompt && <div className="bubble">{t.prompt}</div>}
                  <div className="actions">
                    <CopyButton value={t.prompt} label="Copy message" />
                    <Icon label="Edit in composer" onClick={() => edit(t)}>
                      <Pencil />
                    </Icon>
                  </div>
                </div>
                <div className="assistant">
                  <div className="byline">
                    <img src="/mark.svg" width="22" alt="" />
                    {model?.label || t.model}
                    {t.options.persistent && (
                      <span className="tag">
                        <Clock3 />
                        Persistent
                      </span>
                    )}
                    {t.options.pro && <span className="tag">Pro</span>}
                  </div>
                  {t.summary && (
                    <details className="summary">
                      <summary>
                        Reasoning summary
                        <ChevronDown />
                      </summary>
                      <div className="pre-wrap">{t.summary}</div>
                    </details>
                  )}
                  {t.answer && <Body t={t} files={chat.files} />}
                  {running && <Progress t={t} offline={offline} />}
                  {t.refs.length > 0 && <References refs={t.refs} />}
                  {outputs.length > 0 && (
                    <div className="outputs">
                      <div className="chips">
                        {outputs.map((f) => (
                          <FileCard key={f.id} file={f} refresh={refresh} />
                        ))}
                      </div>
                      {outputs.length > 1 && outputs.every((f) => f.status === 'ready') && (
                        <a href={'/api/turns/' + t.id + '/archive'} download>
                          <Download />
                          Download all (.zip)
                        </a>
                      )}
                      {outputs.find((f) => f.error) && (
                        <p className="error">{outputs.find((f) => f.error)?.error}</p>
                      )}
                    </div>
                  )}
                  {t.state === 'cancelled' && <p className="hint">Stopped</p>}
                  {t.error && (
                    <div className="problem">
                      <b>
                        {t.state === 'incomplete'
                          ? 'Incomplete response'
                          : t.state === 'interrupted'
                            ? 'Connection interrupted'
                            : 'Request failed'}
                      </b>
                      <p>{t.error}</p>
                      {t.recoverable ? (
                        <>
                          <button className="outline" onClick={() => check(t.id, 'resume')}>
                            Check response
                          </button>{' '}
                          <button className="plain" onClick={() => check(t.id, 'stop')}>
                            Stop
                          </button>
                        </>
                      ) : (
                        <button className="outline" onClick={() => edit(t)}>
                          <RotateCw />
                          Edit and retry
                        </button>
                      )}
                    </div>
                  )}
                  {!running && (
                    <div className="actions">
                      {t.answer && <CopyButton value={t.answer} label="Copy response" />}
                      <Popover label="Response details" className="icon" trigger={<Info />} above>
                        {() => (
                          <div className="details">
                            <b>{model?.label || t.model}</b>
                            {t.options.effort && (
                              <div>
                                {t.options.persistent ? 'Persistent' : cap(t.options.effort) + ' effort'}{' '}
                                · {cap(t.options.verbosity)} verbosity
                              </div>
                            )}
                            {t.ended && <div>{duration(t.ended - t.started)} elapsed</div>}
                            {t.usage && (
                              <>
                                <div>{t.usage.input_tokens?.toLocaleString()} input tokens</div>
                                <div>{t.usage.output_tokens?.toLocaleString()} output tokens</div>
                                <div>
                                  {t.usage.output_tokens_details?.reasoning_tokens?.toLocaleString() ??
                                    0}{' '}
                                  reasoning tokens
                                </div>
                              </>
                            )}
                            {t.deadline && <div>Deadline {new Date(t.deadline).toLocaleString()}</div>}
                          </div>
                        )}
                      </Popover>
                    </div>
                  )}
                </div>
              </section>
            )
          })}
        </div>
      </div>
      {away && (
        <Icon label="Scroll to bottom" className="jump" onClick={jump}>
          <ArrowDown />
        </Icon>
      )}
    </div>
  )
}
