import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import {
  ArrowUp,
  ChartNoAxesCombined,
  Check,
  Clock3,
  CodeXml,
  Download,
  FileStack,
  Folder,
  Globe,
  Lightbulb,
  LoaderCircle,
  PanelLeft,
  Paperclip,
  PenLine,
  Plus,
  SlidersHorizontal,
  Square,
  SquarePen,
  X,
} from 'lucide-react'
import {
  active,
  api,
  downloadText,
  id,
  preferences,
  read,
  save,
  type Chat,
  type Home,
  type Model,
  type Options,
  type Project,
  type Turn,
} from './api'
import { ContextFiles, useUploads } from './Files'
import { ChatMenu, type Nav, type Modal } from './Sidebar'
import { Effort, ModelPicker, ResponseSettings, Setup } from './Settings'
import { Icon, useOutsideDrop } from './shared'
import { Messages } from './Messages'

// Project a twisted ribbon onto a rounded triangle. Reuse the paths on every keystroke.
const ribbon = Array.from({ length: 52 }, (_, i) => {
  let path = ''
  for (let j = 0; j < 128; j++) {
    const a = (2 * Math.PI * j) / 128,
      turn = (2 * Math.PI * i) / 52 + 3 * a
    const radius = 34 + 10.9 * Math.cos(turn) + 7 * Math.sin(3 * a)
    const x = radius * Math.cos(a)
    const y = 0.78 * radius * Math.sin(a) + 16 * Math.sin(turn) + 7 * Math.cos(2 * a)
    path += (j ? 'L' : 'M') + x.toFixed(2) + ' ' + y.toFixed(2)
  }
  return <path key={i} d={path + 'Z'} />
})
const welcomeArt = (
  <svg className="welcome-art" viewBox="0 0 120 120" aria-hidden="true">
    <defs>
      <linearGradient id="silk" x1="0" y1="0" x2=".88" y2=".9">
        <stop stopColor="#6ad4ff" />
        <stop offset=".35" stopColor="#259dff" />
        <stop offset=".63" stopColor="#315ffe" />
        <stop offset="1" stopColor="#8554fb" />
      </linearGradient>
    </defs>
    <g
      fill="none"
      stroke="url(#silk)"
      strokeWidth=".77"
      opacity=".91"
      transform="translate(60 61) rotate(12)"
    >
      {ribbon}
    </g>
  </svg>
)

type Props = {
  home: Home
  chat?: Chat
  project?: Project
  nav: Nav
  modal: Modal | null
  collapsed: boolean
  toggle: () => void
  offline: boolean
  refresh: () => void
}
export function Workspace({
  home,
  chat,
  project,
  nav,
  modal,
  collapsed,
  toggle,
  offline,
  refresh,
}: Props) {
  const draft = (chat?.id || project?.id || 'new') + ':draft'
  const [prompt, setPrompt] = useState(() => read<string>(draft, ''))
  const uploads = useUploads(home.maxUpload, draft)
  const input = useRef<HTMLTextAreaElement>(null),
    main = useRef<HTMLElement>(null)
  const drag = useOutsideDrop(uploads.add, main)
  const [busy, setBusy] = useState(false)
  const [selected, setSelected] = useState(chat?.model || project?.model || read('lastModel', ''))
  const model = home.models.find((m) => m.id === selected) || home.models[0]
  const [opts, settings] = useState<Options>(() => (model ? preferences(model) : ({} as Options)))
  const running = chat?.turns.find(active)
  const context = [...(project?.files || []), ...(chat?.files || [])]
  const close = () => nav.modal(null)
  const clientKey = useRef<string | null>(null)
  const focus = () => requestAnimationFrame(() => input.current?.focus())
  const mounted = useRef(true)
  useEffect(
    () => () => {
      mounted.current = false
    },
    [],
  )
  useEffect(() => {
    save(draft, prompt || null)
  }, [draft, prompt])
  useEffect(() => {
    document.title = chat?.title || project?.name || 'Foundry Chat'
  }, [chat?.title, project?.name])
  useLayoutEffect(() => {
    const el = input.current
    if (el) {
      el.style.height = '0'
      el.style.height = el.scrollHeight + 'px'
    }
  }, [prompt])
  useEffect(() => {
    if (window.innerWidth >= 800) focus()
  }, [])
  function pick(m: Model) {
    if (m.id === model?.id) return
    setSelected(m.id)
    save('lastModel', m.id)
    settings(preferences(m))
    focus()
  }
  function change(changes: Partial<Options>) {
    const next = { ...opts, ...changes }
    settings(next)
    save(model.id + ':' + model.family + ':prefs', {
      ...next,
      search: false,
      persistent: false,
      pro: false,
    })
  }
  function edit(t: Turn) {
    setPrompt(t.prompt)
    uploads.include(chat!.files.filter((f) => t.inputs.includes(f.id)))
    focus()
  }
  const saving = chat?.files.some((f) => f.status === 'saving')
  const canSend = (prompt.trim() || uploads.ready.length) && !busy && !uploads.blocked && !running
  // Preserve the local request identity across an ambiguous acknowledgement.
  const payload = JSON.stringify({
    chat: chat?.id,
    project: project?.id,
    model: model?.id,
    prompt,
    files: uploads.ready.map((f) => f.id),
    options: { ...opts, effort: opts.persistent ? 'auto' : opts.effort },
  })
  useEffect(() => {
    clientKey.current = null
  }, [payload])
  async function send() {
    if (!canSend) return
    setBusy(true)
    const key = clientKey.current || id()
    clientKey.current = key
    try {
      const result = await api<{ chat: string }>('turns', 'POST', { ...JSON.parse(payload), id: key })
      save(draft, null)
      save(draft + ':files', null)
      save('lastModel', model.id)
      if (mounted.current) {
        setPrompt('')
        uploads.clear()
        settings({ ...opts, persistent: false, pro: false, search: false })
        if (!chat) nav.open(result.chat)
        else {
          focus()
        }
      }
      nav.reload()
    } catch (e) {
      nav.error((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  function stop() {
    if (!running) return
    api('turns/' + running.id + '/stop', 'POST')
      .then(refresh)
      .catch((e) => nav.error(e.message))
  }
  function start(text: string) {
    setPrompt(text)
    focus()
  }
  function exportChat() {
    if (chat)
      downloadText(
        chat.title.replace(/[^a-z0-9 -]/gi, '_') + '.md',
        '# ' +
          chat.title +
          '\n\n' +
          chat.turns
            .map((t) => '## You\n\n' + t.prompt + '\n\n## ' + t.model + '\n\n' + t.answer)
            .join('\n\n'),
      )
  }
  return (
    <main ref={main} className={chat ? 'chat' : 'start'}>
      <header>
        <div className="head-group">
          {collapsed && (
            <Icon label="Open sidebar" onClick={toggle}>
              <PanelLeft />
            </Icon>
          )}
          {model && <ModelPicker models={home.models} current={model} select={pick} />}
          {project && (
            <button className="project-tag" onClick={() => nav.modal({ project })}>
              <Folder />
              {project.name}
            </button>
          )}
        </div>
        <div className="head-group right">
          {context.length > 0 && (
            <button
              className="plain chat-files"
              title="Chat files"
              aria-label="Chat files"
              onClick={() => nav.modal('context')}
            >
              <Paperclip />
              {context.filter((f) => f.active).length}
            </button>
          )}
          {model && (
            <Icon label="Response settings" onClick={() => nav.modal('response')}>
              <SlidersHorizontal />
            </Icon>
          )}
          {chat ? (
            <>
              <Icon label="Export conversation" className="export" onClick={exportChat}>
                <Download />
              </Icon>
              <ChatMenu nav={nav} chat={chat} />
            </>
          ) : null}
          {collapsed && (
            <Icon label="New chat" onClick={() => nav.open()}>
              <SquarePen />
            </Icon>
          )}
        </div>
      </header>
      {chat && (
        <Messages
          chat={chat}
          models={home.models}
          edit={edit}
          refresh={refresh}
          offline={offline}
          error={nav.error}
        />
      )}
      {!model ? (
        <Setup issues={home.issues} />
      ) : (
        <div className="composer-host">
          <div className="measure">
            {!chat && (
              <div className="welcome">
                {project ? <Folder className="project-logo" /> : welcomeArt}
                <h1>{project?.name || 'What can I help with?'}</h1>
              </div>
            )}
            {model.family === 'basic' && model.profiles.length > 0 && (
              <div className="notice">
                <span>Choose the underlying model to unlock its settings.</span>
                <button className="plain" onClick={() => nav.modal('response')}>
                  Choose profile
                </button>
              </div>
            )}
            {opts.persistent && (
              <div className="notice">
                <Clock3 />
                <span>
                  <b>Persistent for this message</b> · Up to 24 hours. May cost significantly more.
                </span>
                <Icon
                  label="Turn off persistent reasoning"
                  onClick={() => change({ persistent: false })}
                >
                  <X />
                </Icon>
              </div>
            )}
            {opts.pro && (
              <div className="notice">
                Pro for this message · Higher token usage and cost
                <Icon label="Turn off Pro" onClick={() => change({ pro: false })}>
                  <X />
                </Icon>
              </div>
            )}
            <div
              className="composer"
              onClick={(e) => {
                if (e.target === e.currentTarget) focus()
              }}
            >
              {uploads.picker}
              {uploads.chips}
              <textarea
                ref={input}
                rows={1}
                disabled={busy}
                aria-label="Message"
                placeholder={running ? 'Write a follow-up…' : 'Ask anything'}
                value={prompt}
                onChange={(e) => setPrompt(e.target.value)}
                onPaste={(e) => {
                  if (e.clipboardData.files.length) {
                    e.preventDefault()
                    uploads.add([...e.clipboardData.files])
                  }
                }}
                onKeyDown={(e) => {
                  if (
                    e.key === 'Enter' &&
                    !e.shiftKey &&
                    !e.nativeEvent.isComposing &&
                    (!matchMedia('(pointer:coarse)').matches || e.ctrlKey || e.metaKey)
                  ) {
                    e.preventDefault()
                    void send()
                  }
                }}
              />
              <div className="controls">
                <Icon label="Attach files" className="attach" disabled={busy} onClick={uploads.pick}>
                  <Plus />
                </Icon>
                <Effort model={model} options={opts} change={change} />
                {model.search && (
                  <button
                    title={
                      opts.search
                        ? 'Search enabled for this message. Queries may be sent to Bing.'
                        : 'Search the web with Bing'
                    }
                    className={'tool search-tool ' + (opts.search ? 'selected' : '')}
                    aria-label="Web search"
                    aria-pressed={opts.search}
                    onClick={() => change({ search: !opts.search })}
                  >
                    <Globe />
                    <span>Search</span>
                    {opts.search && <Check size={13} />}
                  </button>
                )}
                {running ? (
                  <Icon
                    label="Stop response"
                    className="send stop"
                    disabled={running.state === 'cancelling'}
                    onClick={stop}
                  >
                    {running.state === 'cancelling' ? (
                      <LoaderCircle className="spin" />
                    ) : (
                      <Square fill="currentColor" />
                    )}
                  </Icon>
                ) : (
                  <Icon
                    label="Send message"
                    className="send"
                    disabled={!canSend}
                    onClick={() => void send()}
                  >
                    {busy ? <LoaderCircle className="spin" /> : <ArrowUp />}
                  </Icon>
                )}
              </div>
            </div>
            {!chat && !uploads.items.length && !opts.persistent && (
              <div className={'suggestions ' + (prompt ? 'concealed' : '')}>
                <button
                  onClick={() => {
                    uploads.pick()
                  }}
                >
                  <ChartNoAxesCombined className="teal" />
                  Analyze files
                </button>
                <button onClick={() => start('Help me write ')}>
                  <PenLine className="violet" />
                  Write
                </button>
                <button onClick={() => start('Help me code ')}>
                  <CodeXml className="blue" />
                  Code
                </button>
                <button onClick={() => start('Brainstorm ideas for ')}>
                  <Lightbulb className="orange" />
                  Brainstorm
                </button>
              </div>
            )}
            {chat && (
              <div className="footnote">
                {running
                  ? 'You can switch chats or close this tab while the reply runs.'
                  : saving
                    ? 'Saving downloads. Files still being saved won’t be included if you send now.'
                    : 'AI can make mistakes. Check important information.'}
              </div>
            )}
          </div>
        </div>
      )}
      {drag && (
        <div className="drop">
          <FileStack />
          Drop files to attach
        </div>
      )}
      {modal === 'context' && <ContextFiles files={context} close={close} refresh={refresh} />}
      {modal === 'response' && model && (
        <ResponseSettings
          mapped={(m) => {
            settings(preferences(m))
            nav.reload()
          }}
          model={model}
          options={opts}
          change={change}
          close={close}
        />
      )}
    </main>
  )
}
