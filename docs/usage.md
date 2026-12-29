# Projects and files

## What the model receives

| Scope | Where to manage it | What the next message includes |
| --- | --- | --- |
| Project | **New project** or the menu beside a project | Shared instructions and active project files. The project model is the default for new chats. |
| Chat | **Chat files** in the header | Selected uploads and saved results from this chat. |
| Draft | **+**, drag and drop, or paste a screenshot | New attachments. The app stages them locally before sending. |

Each request includes the visible conversation history. Excluding a file keeps its local download and any text already quoted in messages. Switching deployments can send history and selected files to a different resource. Check the selection before sending.

Use **Move to project** in the chat menu to change the shared context. Deleting a project removes its instructions and files but keeps its chats.

## File types and limits

**Response settings → Code Interpreter** enables Python for analysis and file creation. Azure may charge for these sessions. With Code Interpreter off, the following inputs can go directly to the model:

- **Documents and images:** PDF, Word, PowerPoint, RTF, ODT, PNG, JPEG, GIF and WebP, with a combined size under 49 MiB.
- **Text and source files:** up to 384 KiB of inline text per message, encoded as UTF-8 or BOM-marked UTF-16.
- **CSV and TSV:** up to 32 KiB each, counted toward the inline text limit.

Workbooks, larger tables, archives and selections over 50 files require Code Interpreter. The app bundles large groups and unsupported extensions in a ZIP of up to 512 MiB. A message accepts up to 300 new attachments. The [local upload limit](configuration.md#local-settings) applies to each file.

If a selected file requires a tool that is off, the draft stays intact. Change the file selection, enable the tool or switch deployments before sending again.

## Save and reuse results

Wait for **Saving…** to finish before sending a follow-up. Select a file card to download a result. **Download all (.zip)** appears once every file in a multi-file response is ready. **Export conversation** saves Markdown only; download the files separately.

The app reuses saved files, not Python variables or temporary workspace contents. When a result replaces an earlier file of the same name, the previous download stays available but is excluded from future requests, even if the replacement fails. **Chat files** can include it again.

Replies continue after the tab closes. Leave Docker running until the files are saved. For interrupted replies or failed transfers, see [Recovery](troubleshooting.md#recovery).

## Find a chat or file

- **Search chats** (`Ctrl+K` or `⌘K`) searches titles, messages, project names and filenames.
- **Files** lists uploads and results with links to their chat or project.
- **New chat** (`Ctrl+Shift+O` or `⌘Shift+O`) starts a separate conversation.

## Storage and privacy

The browser stores drafts and preferences. The local service keeps the API key out of the browser and saves chats, uploads and results in `data/` without application-level encryption. On startup it removes unattached uploads older than seven days.

Foundry receives the selected files, messages and project instructions. Background jobs use `store=true`. Azure retention for uploaded files is separate from response retention. Deleting a chat removes local chat data, not copies held by Azure.

To back up chats and files, wait for replies and transfers to finish, run `docker compose down` and copy the entire `data/` directory. Store `.env` and any organization CA bundle securely. Run only one app process per data directory.

[Foundry Chat](../README.md) · [Configuration](configuration.md) · [Troubleshooting](troubleshooting.md)
