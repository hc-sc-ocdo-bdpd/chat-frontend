import { useEffect, useRef, useState } from 'react'
import {
  Archive,
  Download,
  FileChartColumn,
  FileCode2,
  FileText,
  LoaderCircle,
  Paperclip,
  RotateCw,
  X,
} from 'lucide-react'
import { api, id, read, save, size, type Saved } from './api'
import { Dialog, Icon, Toggle } from './shared'

type Pending = {
  key: string
  name: string
  file?: File
  saved?: Saved
  progress?: number
  error?: string
}
export function useUploads(max: number, draft?: string, initial: Saved[] = []) {
  const [items, set] = useState<Pending[]>(() =>
    (draft ? read<Saved[]>(draft + ':files', []) : initial).map((saved) => ({
      key: saved.id,
      name: saved.name,
      saved,
    })),
  )
  const running = useRef(new Map<string, XMLHttpRequest>())
  const input = useRef<HTMLInputElement>(null)
  useEffect(() => {
    const pending = running.current
    return () => {
      pending.forEach((xhr) => xhr.abort())
    }
  }, [])
  useEffect(() => {
    if (draft)
      save(
        draft + ':files',
        items.flatMap((i) => (i.saved ? [i.saved] : [])),
      )
  }, [items, draft])
  function patch(key: string, values: Partial<Pending>) {
    set((list) => list.map((p) => (p.key === key ? { ...p, ...values } : p)))
  }
  function upload(file: File, key: string) {
    if (!file.size || file.size > max) {
      patch(key, { error: !file.size ? 'File is empty' : 'Limit is ' + size(max) })
      return
    }
    const xhr = new XMLHttpRequest()
    running.current.set(key, xhr)
    xhr.open('POST', '/api/files?name=' + encodeURIComponent(file.name))
    xhr.setRequestHeader('X-Chat', '1')
    xhr.responseType = 'json'
    xhr.upload.onprogress = (e) => {
      if (e.lengthComputable) patch(key, { progress: Math.round((100 * e.loaded) / e.total) })
    }
    xhr.onload = () => {
      if (xhr.status === 200 && xhr.response?.id) {
        patch(key, { saved: xhr.response, file: undefined })
      } else
        patch(key, {
          error: typeof xhr.response?.detail === 'string' ? xhr.response.detail : 'Upload failed',
        })
    }
    xhr.onerror = () => patch(key, { error: 'Upload failed' })
    xhr.onloadend = () => running.current.delete(key)
    patch(key, { progress: 0, error: undefined })
    xhr.send(file)
  }
  function add(files: File[]) {
    const next = files.map((file) => ({ name: file.name, key: id(), file }))
    set((prev) => [...prev, ...next])
    next.forEach((p) => upload(p.file, p.key))
  }
  function remove(p: Pending) {
    running.current.get(p.key)?.abort()
    if (p.saved && !p.saved.chat && !p.saved.project)
      void api('files/' + p.saved.id, 'DELETE').catch(() => {})
    set((items) => items.filter((a) => a.key !== p.key))
  }
  const picker = (
    <input
      ref={input}
      hidden
      type="file"
      multiple
      aria-label="Choose files"
      onChange={(e) => {
        add(Array.from(e.currentTarget.files || []))
        e.currentTarget.value = ''
      }}
    />
  )
  const chips = items.length > 0 && (
    <div className="chips">
      {items.map((p) => (
        <div key={p.key} className={'file-card pending ' + (p.error ? 'bad' : '')}>
          <FileMark name={p.name} file={p.saved} />
          <div className="file-data">
            <b title={p.name}>{p.name}</b>
            <small>
              {p.error ||
                (p.saved
                  ? size(p.saved.size)
                  : p.progress === 100
                    ? 'Saving…'
                    : (p.progress || 0) + '%')}
            </small>
          </div>
          {p.error && p.file && (
            <Icon label={'Retry ' + p.name} onClick={() => upload(p.file!, p.key)}>
              <RotateCw />
            </Icon>
          )}
          <Icon label={'Remove ' + p.name} onClick={() => remove(p)}>
            <X />
          </Icon>
        </div>
      ))}
    </div>
  )
  const ready = items.flatMap((p) => (p.saved ? [p.saved] : []))
  return {
    items,
    add,
    pick: () => input.current?.click(),
    picker,
    chips,
    ready,
    blocked: ready.length !== items.length,
    include: (files: Saved[]) =>
      set((prev) => [
        ...prev,
        ...files
          .filter((f) => !prev.some((x) => x.saved?.id === f.id))
          .map((saved) => ({ key: saved.id, name: saved.name, saved })),
      ]),
    clear: () => {
      set([])
      if (draft) save(draft + ':files', null)
    },
  }
}
export const imageFile = (name: string) => /\.(png|jpe?g|webp|gif)$/i.test(name)
function FileMark({ name, file }: { name: string; file?: Saved }) {
  if (file?.status === 'ready' && imageFile(name))
    return <img className="file-img" alt="" src={'/api/files/' + file.id + '?preview=true'} />
  const [Symbol, tone] = /\.pdf$/i.test(name)
    ? [FileText, 'red']
    : /\.(xlsx?|csv|tsv)$/i.test(name)
      ? [FileChartColumn, 'green']
      : /\.(zip|7z|rar|tar|gz)$/i.test(name)
        ? [Archive, 'amber']
        : /\.(json|html|js|tsx?|py|css)$/i.test(name)
          ? [FileCode2, 'purple']
          : [FileText, 'blue']
  return (
    <span className={'file-mark ' + tone}>
      <Symbol />
    </span>
  )
}
export function FileCard({ file: f, refresh }: { file: Saved; refresh: () => void }) {
  const [error, setError] = useState('')
  const contents = (
    <>
      <FileMark file={f} name={f.name} />
      <div className="file-data">
        <b title={f.name}>{f.name}</b>
        <small>
          {f.status === 'saving'
            ? 'Saving…'
            : f.status === 'failed'
              ? 'Couldn’t save file'
              : size(f.size)}
        </small>
      </div>
    </>
  )
  return f.status === 'ready' ? (
    <a className="file-card" download href={'/api/files/' + f.id} title={'Download ' + f.name}>
      {contents}
      <Download size={16} />
    </a>
  ) : (
    <div className="file-card" title={error || f.error || ''}>
      {contents}
      {f.status === 'saving' ? (
        <LoaderCircle className="spin" />
      ) : (
        <Icon
          label="Retry download"
          onClick={() =>
            api('files/' + f.id + '/retry', 'POST')
              .then(refresh)
              .catch((e) => setError(e.message))
          }
        >
          <RotateCw />
        </Icon>
      )}
    </div>
  )
}
export function ContextFiles({
  files,
  close,
  refresh,
}: {
  files: Saved[]
  close: () => void
  refresh: () => void
}) {
  const [error, setError] = useState('')
  return (
    <Dialog title="Chat files" close={close}>
      <p className="hint">
        Choose which files to include in future replies. Switching a file off keeps its download and
        earlier messages.
      </p>
      {files.map((f) => (
        <div key={f.id} className="file-line">
          <FileCard file={f} refresh={refresh} />
          {f.kind === 'project' ? (
            <small>Project</small>
          ) : (
            f.status === 'ready' && (
              <Toggle
                label={'Include ' + f.name}
                value={!!f.active}
                set={(active) =>
                  api('files/' + f.id, 'PATCH', { active })
                    .then(refresh)
                    .catch((e) => setError(e.message))
                }
              />
            )
          )}
        </div>
      ))}
      {error && <p className="error">{error}</p>}
    </Dialog>
  )
}
export function UploadAction({ pick }: { pick: () => void }) {
  return (
    <button type="button" className="outline" onClick={pick}>
      <Paperclip />
      Add files
    </button>
  )
}
