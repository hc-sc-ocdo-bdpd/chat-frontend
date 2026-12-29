import { useEffect, useState } from 'react'
import {
  Check,
  Ellipsis,
  FileStack,
  Folder,
  FolderInput,
  FolderPlus,
  HardDrive,
  LoaderCircle,
  MessageSquare,
  PanelLeft,
  Pencil,
  Pin,
  PinOff,
  Plus,
  Search,
  Settings,
  SquarePen,
  Trash2,
} from 'lucide-react'
import { api, save, type Conversation, type Home, type Project, type Saved } from './api'
import { Dialog, Icon, Popover } from './shared'
import { FileCard, UploadAction, useUploads } from './Files'

const mac = /Mac|iPhone|iPad/.test(navigator.platform)
export type Modal =
  | 'search'
  | 'settings'
  | 'library'
  | 'response'
  | 'context'
  | { project: Project | null }
  | { action: 'delete' | 'rename' | 'move'; chat: Conversation }
export type Nav = {
  open: (chat?: string, project?: string) => void
  modal: (dialog: Modal | null) => void
  reload: () => void
  error: (message: string) => void
}
export function ChatMenu({ chat: c, nav }: { chat: Conversation; nav: Nav }) {
  return (
    <Popover className="icon more" label="Chat options" width={192} align="right" trigger={<Ellipsis />}>
      {(close) => (
        <>
          <button
            onClick={() => {
              close()
              nav.modal({ action: 'rename', chat: c })
            }}
          >
            <Pencil />
            Rename
          </button>
          <button
            onClick={() => {
              close()
              void api('chats/' + c.id, 'PATCH', { pinned: !c.pinned })
                .then(nav.reload)
                .catch((e) => nav.error(e.message))
            }}
          >
            {c.pinned ? <PinOff /> : <Pin />}
            {c.pinned ? 'Unpin' : 'Pin chat'}
          </button>
          <button
            onClick={() => {
              close()
              nav.modal({ action: 'move', chat: c })
            }}
          >
            <FolderInput />
            Move to project
          </button>
          <hr />
          <button
            className="danger"
            onClick={() => {
              close()
              nav.modal({ action: 'delete', chat: c })
            }}
          >
            <Trash2 />
            Delete
          </button>
        </>
      )}
    </Popover>
  )
}
export function Sidebar({
  home,
  nav,
  current,
  project,
  hide,
}: {
  home: Home
  nav: Nav
  current?: string
  project?: string
  hide: () => void
}) {
  const chats = home.chats.filter((c) => !project || project === c.project)
  return (
    <aside>
      <div className="brand">
        <img src="/mark.svg" width="29" alt="" />
        Foundry Chat
        <Icon label="Close sidebar" onClick={hide}>
          <PanelLeft />
        </Icon>
      </div>
      <nav>
        <button className="nav-btn new-chat" onClick={() => nav.open()}>
          <SquarePen />
          New chat<kbd>{mac ? '⇧ ⌘ O' : 'Ctrl ⇧ O'}</kbd>
        </button>
        <button className="nav-btn" onClick={() => nav.modal('search')}>
          <Search />
          Search chats<kbd>{mac ? '⌘ K' : 'Ctrl K'}</kbd>
        </button>
        <button className="nav-btn" onClick={() => nav.modal('library')}>
          <FileStack />
          Files
        </button>
      </nav>
      <div className="side-scroll">
        <div className="group-head">
          Projects
          {home.projects.length > 0 && (
            <Icon label="New project" onClick={() => nav.modal({ project: null })}>
              <Plus />
            </Icon>
          )}
        </div>
        {!home.projects.length && (
          <button className="nav-btn" onClick={() => nav.modal({ project: null })}>
            <FolderPlus />
            New project
          </button>
        )}
        {home.projects.map((p) => (
          <div key={p.id} className={'row ' + (project === p.id ? 'current' : '')}>
            <button className="nav-btn" onClick={() => nav.open(undefined, p.id)}>
              <Folder />
              <span>{p.name}</span>
            </button>
            <Icon className="more" label={'Edit ' + p.name} onClick={() => nav.modal({ project: p })}>
              <Ellipsis />
            </Icon>
          </div>
        ))}
        {project && (
          <button className="nav-btn subtle" onClick={() => nav.open()}>
            View all chats
          </button>
        )}
        {chats.length > 0 ? (
          <>
            {[true, false].map((pin) => {
              const group = chats.filter((c) => !!c.pinned === pin)
              return (
                group.length > 0 && (
                  <section key={String(pin)}>
                    <div className="group-head">
                      {pin ? 'Pinned' : project ? 'Project chats' : 'Recent chats'}
                    </div>
                    {group.map((c) => (
                      <div key={c.id} className={'row ' + (c.id === current ? 'current' : '')}>
                        <button
                          className="nav-btn chat-link"
                          title={c.title}
                          onClick={() => nav.open(c.id)}
                        >
                          {pin && <Pin size={14} />}
                          <span>{c.title}</span>
                          {c.running ? (
                            <LoaderCircle className="spin" size={15} />
                          ) : c.unread && c.id !== current ? (
                            <i className="dot" />
                          ) : null}
                        </button>
                        <ChatMenu chat={c} nav={nav} />
                      </div>
                    ))}
                  </section>
                )
              )
            })}
          </>
        ) : (
          <>
            <div className="group-head">Recent chats</div>
            <div className="empty-side">Your chats will appear here.</div>
          </>
        )}
      </div>
      <button className="workspace" onClick={() => nav.modal('settings')} aria-label="Settings">
        <span className="avatar">
          <HardDrive />
        </span>
        <span>
          Local workspace<small>Microsoft Foundry</small>
        </span>
        <Settings />
      </button>
    </aside>
  )
}

export function SearchDialog({ files, nav, close }: { files: boolean; nav: Nav; close: () => void }) {
  const [q, set] = useState(''),
    [results, show] = useState<Conversation[]>([]),
    [library, list] = useState<Saved[]>([])
  const [error, fail] = useState('')
  const [version, bump] = useState(0)
  useEffect(() => {
    if (library.some((f) => f.status === 'saving')) {
      const t = setTimeout(() => bump((n) => n + 1), 1600)
      return () => clearTimeout(t)
    }
  }, [library])
  useEffect(() => {
    const controller = new AbortController()
    const t = setTimeout(() => {
      const path = (files ? 'library' : 'search') + '?q=' + encodeURIComponent(q)
      const action = files
        ? api<Saved[]>(path, 'GET', undefined, controller.signal).then(list)
        : api<Conversation[]>(path, 'GET', undefined, controller.signal).then(show)
      action.catch((e) => {
        if (e.name !== 'AbortError') fail(e.message)
      })
    }, 100)
    return () => {
      clearTimeout(t)
      controller.abort()
    }
  }, [q, files, version])
  return (
    <Dialog title={files ? 'Files' : 'Search chats'} close={close} wide>
      <div className="search-field">
        <Search />
        <input
          autoFocus
          placeholder={files ? 'Search files' : 'Search titles and messages'}
          value={q}
          onChange={(e) => set(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && !files && results.length) nav.open(results[0].id)
          }}
        />
      </div>
      <div className="results">
        {files
          ? library.map((f) => (
              <div className="file-line" key={f.id}>
                <FileCard file={f} refresh={() => bump((n) => n + 1)} />
                <button
                  className="plain"
                  onClick={() => nav.open(f.chat || undefined, f.project || undefined)}
                >
                  {f.project ? 'Project' : 'Open chat'}
                </button>
              </div>
            ))
          : results.map((c) => (
              <button className="result" key={c.id} onClick={() => nav.open(c.id)}>
                <MessageSquare />
                <span>{c.title}</span>
                <small>{new Date(c.updated * 1000).toLocaleDateString()}</small>
              </button>
            ))}
        {!(files ? library : results).length && (
          <p className="hint">
            {q
              ? 'No matches found.'
              : files
                ? 'Uploads and saved downloads will appear here.'
                : 'No conversations yet.'}
          </p>
        )}
        {error && <p className="error">{error}</p>}
      </div>
    </Dialog>
  )
}
export function ProjectEditor({
  home,
  p,
  close,
  nav,
}: {
  home: Home
  p: Project | null
  close: () => void
  nav: Nav
}) {
  const [name, setName] = useState(p?.name ?? ''),
    [instructions, setInstructions] = useState(p?.instructions ?? ''),
    [model, setModel] = useState(home.models.some((m) => m.id === p?.model) ? (p?.model ?? '') : '')
  const [error, fail] = useState(''),
    [busy, setBusy] = useState(false),
    [deleting, confirm] = useState(false)
  const uploads = useUploads(home.maxUpload, undefined, p?.files)
  async function submit() {
    setBusy(true)
    try {
      if (deleting && p) {
        await api('projects/' + p.id, 'DELETE')
        nav.open()
      } else {
        const data = { name, instructions, model: model || null, files: uploads.ready.map((f) => f.id) }
        const result = await api<{ id: string }>('projects' + (p ? '?id=' + p.id : ''), 'POST', data)
        if (!p) nav.open(undefined, result.id)
      }
      nav.reload()
      close()
    } catch (e) {
      fail((e as Error).message)
      setBusy(false)
    }
  }
  return (
    <Dialog title={deleting ? 'Delete project?' : p ? 'Edit project' : 'New project'} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault()
          void submit()
        }}
      >
        {deleting ? (
          <p>Project files and instructions will be removed. Chats stay in your history.</p>
        ) : (
          <>
            <label className="field">
              Name
              <input
                autoFocus
                required
                maxLength={100}
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="Project name"
              />
            </label>
            <label className="field">
              Instructions
              <textarea
                rows={4}
                maxLength={30000}
                placeholder="What should the model know about this project?"
                value={instructions}
                onChange={(e) => setInstructions(e.target.value)}
              />
            </label>
            <label className="field">
              Default model
              <select value={model} onChange={(e) => setModel(e.target.value)}>
                <option value="">Last used</option>
                {home.models.map((m) => (
                  <option key={m.id} value={m.id}>
                    {m.label}
                  </option>
                ))}
              </select>
            </label>
            <div className="setting">
              <span>
                Project files<small>Included in every project chat</small>
              </span>
              <UploadAction pick={uploads.pick} />
            </div>
            {uploads.picker}
            {uploads.chips}
          </>
        )}
        {error && <p className="error">{error}</p>}
        <div className="buttons">
          {p && !deleting ? (
            <button type="button" className="plain danger" onClick={() => confirm(true)}>
              Delete project
            </button>
          ) : (
            <button className="plain" type="button" onClick={close}>
              Cancel
            </button>
          )}
          <button
            className={deleting ? 'primary red-bg' : 'primary'}
            disabled={busy || (!deleting && (!name.trim() || uploads.blocked))}
          >
            {deleting ? 'Delete' : p ? 'Save' : 'Create project'}
          </button>
        </div>
      </form>
    </Dialog>
  )
}
export function EditChat({
  action,
  chat: c,
  current,
  home,
  nav,
  close,
}: {
  action: 'move' | 'delete' | 'rename'
  chat: Conversation
  current?: string
  home: Home
  nav: Nav
  close: () => void
}) {
  const [title, set] = useState(c.title),
    [error, fail] = useState('')
  async function submit(project?: string | null) {
    try {
      await api(
        'chats/' + c.id,
        action === 'delete' ? 'DELETE' : 'PATCH',
        action === 'move' ? { project } : action === 'rename' ? { title } : undefined,
      )
      if (action === 'delete') {
        save(c.id + ':draft', null)
        save(c.id + ':draft:files', null)
        if (c.id === current) nav.open()
      }
      nav.reload()
      close()
    } catch (e) {
      fail((e as Error).message)
    }
  }
  return (
    <Dialog
      title={
        action === 'delete' ? 'Delete chat?' : action === 'move' ? 'Move to project' : 'Rename chat'
      }
      close={close}
    >
      {action === 'move' ? (
        <>
          {[[null, 'No project'], ...home.projects.map((p) => [p.id, p.name])].map(([id, name]) => (
            <button className="result" key={id} onClick={() => submit(id)}>
              <Folder />
              <span>{name}</span>
              {c.project === id && <Check />}
            </button>
          ))}
        </>
      ) : (
        <form
          onSubmit={(e) => {
            e.preventDefault()
            void submit()
          }}
        >
          {action === 'delete' ? (
            <p>This deletes “{c.title}” and its local chat files. This can’t be undone.</p>
          ) : (
            <label className="field">
              Title
              <input
                autoFocus
                onFocus={(e) => e.target.select()}
                maxLength={160}
                required
                value={title}
                onChange={(e) => set(e.target.value)}
              />
            </label>
          )}
          <div className="buttons">
            <button type="button" className="plain" onClick={close}>
              Cancel
            </button>
            <button className={'primary ' + (action === 'delete' ? 'red-bg' : '')}>
              {action === 'delete' ? 'Delete' : 'Save'}
            </button>
          </div>
        </form>
      )}
      {error && <p className="error">{error}</p>}
    </Dialog>
  )
}
