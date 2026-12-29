import { createRoot } from 'react-dom/client'
import { useCallback, useEffect, useRef, useState } from 'react'
import { LoaderCircle, X } from 'lucide-react'
import { api, active, read, save, type Chat, type Home, type Turn } from './api'
import { AppSettings } from './Settings'
import { EditChat, ProjectEditor, SearchDialog, Sidebar, type Modal, type Nav } from './Sidebar'
import { Workspace } from './Chat'
import { Icon } from './shared'
import '@fontsource-variable/inter'
import './style.css'

const narrow = matchMedia('(max-width: 800px)')
function route() {
  const parts = location.hash.slice(1).split('/')
  return { id: parts[0] === 'c' ? parts[1] : undefined, folder: parts[0] === 'p' ? parts[1] : undefined }
}
function App() {
  const [{ id, folder }, setRoute] = useState(route)
  const [home, setHome] = useState<Home>(),
    [chat, setChat] = useState<Chat>()
  const [error, report] = useState(''),
    [offline, setOffline] = useState(false)
  const [loadError, loadFailure] = useState('')
  const [modal, show] = useState<Modal | null>(null)
  const [theme, setTheme] = useState(read('theme', 'system'))
  const [small, resize] = useState(narrow.matches)
  const [hidden, hide] = useState(() => narrow.matches || read('collapsed', false))
  const epoch = useRef(0),
    homeEpoch = useRef(0)
  const fresh = chat?.id === id ? chat : undefined
  const running = fresh?.turns.find(active)?.id
  const saving = fresh?.files.some((f) => f.status === 'saving')
  const loadHome = useCallback(async () => {
    const n = ++homeEpoch.current
    try {
      const result = await api<Home>('home')
      if (n === homeEpoch.current) {
        setHome(result)
      }
    } catch (e) {
      loadFailure((e as Error).message)
      report((e as Error).message)
    }
  }, [])
  const refresh = useCallback(async () => {
    if (!id) return
    const n = ++epoch.current
    try {
      const data = await api<Chat>('chats/' + id)
      if (n !== epoch.current) return
      setChat(data)
      loadFailure('')
      setOffline(false)
      if (data.unread && document.visibilityState === 'visible') {
        await api('chats/' + id, 'PATCH', { unread: false })
        void loadHome()
      }
    } catch (e) {
      if (n === epoch.current) {
        loadFailure((e as Error).message)
        report((e as Error).message)
      }
    }
  }, [id, loadHome])
  const nav: Nav = {
    open: (chatId, projectId) => {
      show(null)
      if (narrow.matches) hide(true)
      const hash = chatId ? 'c/' + chatId : projectId ? 'p/' + projectId : ''
      if (location.hash.slice(1) === hash) {
        document.querySelector<HTMLTextAreaElement>('.composer textarea')?.focus()
      } else location.hash = hash
    },
    error: report,
    modal: show,
    reload: () => {
      void loadHome()
      void refresh()
    },
  }
  function toggle() {
    hide(!hidden)
    if (!small) save('collapsed', !hidden)
  }
  useEffect(() => {
    const navigate = () => {
      epoch.current++
      setRoute(route())
      show(null)
      report('')
      loadFailure('')
      setChat(undefined)
      setOffline(false)
    }
    const media = () => {
      resize(narrow.matches)
      hide(narrow.matches || read('collapsed', false))
    }
    const key = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        show('search')
      }
      if ((e.metaKey || e.ctrlKey) && e.shiftKey && e.key.toLowerCase() === 'o') {
        e.preventDefault()
        show(null)
        location.hash = ''
      }
      if (e.key === 'Escape' && narrow.matches) hide(true)
    }
    window.addEventListener('hashchange', navigate)
    narrow.addEventListener('change', media)
    window.addEventListener('keydown', key)
    return () => {
      window.removeEventListener('hashchange', navigate)
      narrow.removeEventListener('change', media)
      window.removeEventListener('keydown', key)
    }
  }, [])
  useEffect(() => {
    document.documentElement.dataset.theme = theme
  }, [theme])
  useEffect(() => {
    void loadHome()
    void refresh()
    const visible = () => {
      if (document.visibilityState === 'visible') {
        void loadHome()
        void refresh()
      }
    }
    document.addEventListener('visibilitychange', visible)
    return () => document.removeEventListener('visibilitychange', visible)
  }, [loadHome, refresh])
  const otherRunning = home?.chats.some((c) => c.running && c.id !== id)
  useEffect(() => {
    if (!otherRunning && !saving) return
    const t = setInterval(
      () => {
        if (otherRunning) void loadHome()
        if (saving) void refresh()
      },
      saving ? 1600 : 5000,
    )
    return () => clearInterval(t)
  }, [refresh, loadHome, otherRunning, saving])
  useEffect(() => {
    if (!running) return
    const source = new EventSource('/api/turns/' + running + '/events')
    let answer = ''
    source.onmessage = (e) => {
      const turn = JSON.parse(e.data) as Turn & { append?: string }
      answer = turn.append === undefined ? turn.answer : answer + turn.append
      turn.answer = answer
      setOffline(false)
      setChat((prev) =>
        prev?.id === id && prev
          ? { ...prev, turns: prev.turns.map((t) => (t.id === turn.id ? turn : t)) }
          : prev,
      )
      if (!active(turn)) {
        source.close()
        void refresh()
        void loadHome()
      }
    }
    source.onerror = () => setOffline(true)
    source.onopen = () => setOffline(false)
    return () => source.close()
  }, [running, id, refresh, loadHome])
  useEffect(() => {
    if (!offline) return
    const t = setInterval(() => void refresh(), 4000)
    return () => clearInterval(t)
  }, [offline, refresh])
  useEffect(() => {
    if (!error) return
    const t = setTimeout(() => report(''), 9000)
    return () => clearTimeout(t)
  }, [error])
  const close = () => show(null)
  const project = home?.projects.find((p) => p.id === (fresh?.project || folder))
  return (
    <div className="app">
      {home && !hidden && (
        <>
          <Sidebar home={home} current={id} project={project?.id} nav={nav} hide={toggle} />
          {small && <div className="backdrop" onClick={toggle} />}
        </>
      )}
      {!home || (id && !fresh) ? (
        <div className="loading">
          {loadError ? (
            <>
              <p>{loadError}</p>
              <button
                className="outline"
                onClick={() => {
                  location.hash = ''
                  location.reload()
                }}
              >
                Reload home
              </button>
            </>
          ) : (
            <LoaderCircle className="spin" />
          )}
        </div>
      ) : (
        <Workspace
          key={id || folder || 'new'}
          {...{ home, chat: fresh, project, nav, modal, collapsed: hidden, toggle, offline, refresh }}
        />
      )}
      {home && modal === 'settings' && (
        <AppSettings home={home} close={close} theme={theme} onTheme={setTheme} />
      )}
      {home && (modal === 'search' || modal === 'library') && (
        <SearchDialog files={modal === 'library'} nav={nav} close={close} />
      )}
      {home &&
        modal &&
        typeof modal === 'object' &&
        ('project' in modal ? (
          <ProjectEditor p={modal.project} close={close} home={home} nav={nav} />
        ) : (
          <EditChat
            action={modal.action}
            chat={modal.chat}
            current={id}
            home={home}
            nav={nav}
            close={close}
          />
        ))}
      {error && (
        <div className="toast" role="alert">
          {error}
          <Icon label="Dismiss" onClick={() => report('')}>
            <X />
          </Icon>
        </div>
      )}
    </div>
  )
}
createRoot(document.getElementById('root')!).render(<App />)
