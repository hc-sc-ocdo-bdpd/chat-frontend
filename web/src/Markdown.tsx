import { memo, type ReactNode, isValidElement } from 'react'
import Markdown, { defaultUrlTransform } from 'react-markdown'
import remarkGfm from 'remark-gfm'
import remarkMath from 'remark-math'
import rehypeKatex from 'rehype-katex'
import 'katex/dist/katex.min.css'
import hljs from 'highlight.js/lib/common'
import { CopyButton } from './shared'
import { imageFile } from './Files'
import type { Saved } from './api'

function text(node: ReactNode): string {
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  if (Array.isArray(node)) return node.map(text).join('')
  return isValidElement<{ children?: ReactNode }>(node) ? text(node.props.children) : ''
}
function Code({ children }: { children?: ReactNode }) {
  const code = text(children).replace(/\n$/, '')
  const name = isValidElement<{ className?: string }>(children)
    ? children.props.className?.replace(/^language-/, '')
    : ''
  const formatted =
    name && code.length < 120000 && hljs.getLanguage(name)
      ? hljs.highlight(code, { language: name, ignoreIllegals: true }).value
      : null
  return (
    <div className="code">
      <div>
        <span>{name || 'Code'}</span>
        <CopyButton label="Copy code" value={code} />
      </div>
      <pre>
        {formatted ? <code dangerouslySetInnerHTML={{ __html: formatted }} /> : <code>{code}</code>}
      </pre>
    </div>
  )
}
// Foundry models use both TeX and dollar delimiters. Leave code samples alone.
function normalizeMath(value: string) {
  return value
    .split(/(`{3}[\s\S]*?`{3}|~~~[\s\S]*?~~~|`[^`\n]*`)/g)
    .map((part, i) =>
      i % 2
        ? part
        : part
            .replace(/\\\[([\s\S]*?)\\\]/g, (_, math) => '\n\n$$\n' + math + '\n$$\n\n')
            .replace(/\\\(([^\n]*?)\\\)/g, (_, math) => '$' + math + '$'),
    )
    .join('')
}

export default memo(function Answer({ value, files }: { value: string; files: Saved[] }) {
  function local(url: string) {
    let name = ''
    try {
      name = decodeURIComponent(url).split('/').pop() || ''
    } catch {
      return
    }
    const found = files.filter((f) => f.name === name && f.status === 'ready')
    return found.length === 1 ? '/api/files/' + found[0].id : undefined
  }
  const sandbox = (url: string) => /^(sandbox:)?\/mnt\/data\//.test(url)
  return (
    <div className="markdown">
      <Markdown
        remarkPlugins={[remarkGfm, remarkMath]}
        rehypePlugins={[[rehypeKatex, { trust: false, maxSize: 30, maxExpand: 500 }]]}
        urlTransform={(url) => (sandbox(url) ? url : defaultUrlTransform(url))}
        components={{
          pre: Code,
          table: ({ children }) => (
            <div className="table-scroll">
              <table>{children}</table>
            </div>
          ),
          a: ({ href = '', children }) => {
            if (sandbox(href)) {
              const path = local(href)
              return path ? (
                <a download href={path}>
                  {children}
                </a>
              ) : (
                <span>{children}</span>
              )
            }
            return /^https?:\/\//i.test(href) ? (
              <a target="_blank" rel="noopener noreferrer" href={href}>
                {children}
              </a>
            ) : (
              <span>{children}</span>
            )
          },
          img: ({ src, alt }) => {
            const url = typeof src === 'string' ? src : ''
            const path = sandbox(url) && imageFile(url) && local(url)
            if (path)
              return (
                <a href={path} download>
                  <img src={path + '?preview=true'} alt={alt || 'Generated image'} />
                </a>
              )
            return /^https?:\/\//i.test(url) ? (
              <a href={url} target="_blank" rel="noopener noreferrer">
                {alt || 'View image'}
              </a>
            ) : (
              <span>{alt}</span>
            )
          },
        }}
      >
        {normalizeMath(value)}
      </Markdown>
    </div>
  )
})
